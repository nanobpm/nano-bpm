import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { decide, markerFor, queueComment, readRequiredChecks } from "./dependabot-auto-queue.mjs";

const BOT = "nano-release";

const required = readRequiredChecks(
  readFileSync(new URL("../AGENTS.md", import.meta.url), "utf8"),
);
const SHA = "abc123";
const green = () => ({
  author: { login: "app/dependabot" },
  baseRefName: "main",
  isDraft: false,
  mergeable: "MERGEABLE",
  headRefOid: SHA,
  comments: [],
  statusCheckRollup: required.map(({ name }) => ({
    __typename: "CheckRun", name, status: "COMPLETED", conclusion: "SUCCESS",
  })),
});

test("queues a green Dependabot PR", () => {
  assert.deepEqual(decide(green(), required, BOT).queue, true);
});

test("skipped required checks are accepted", () => {
  const pr = green();
  pr.statusCheckRollup[0].conclusion = "SKIPPED";
  assert.equal(decide(pr, required, BOT).queue, true);
});

for (const [label, mutate] of [
  ["non-Dependabot author", (pr) => (pr.author.login = "jwulf")],
  ["other base", (pr) => (pr.baseRefName = "release")],
  ["draft", (pr) => (pr.isDraft = true)],
  ["conflicting", (pr) => (pr.mergeable = "CONFLICTING")],
  ["unknown mergeability", (pr) => (pr.mergeable = "UNKNOWN")],
  ["failing required check", (pr) => (pr.statusCheckRollup[0].conclusion = "FAILURE")],
  ["pending required check", (pr) => {
    pr.statusCheckRollup[0].status = "IN_PROGRESS";
    pr.statusCheckRollup[0].conclusion = null;
  }],
  ["missing required check", (pr) => pr.statusCheckRollup.shift()],
  ["failing extra check", (pr) => pr.statusCheckRollup.push({
    __typename: "CheckRun", name: "audit", status: "COMPLETED", conclusion: "FAILURE" })],
  ["pending status context", (pr) => pr.statusCheckRollup.push({
    __typename: "StatusContext", context: "ext", state: "PENDING" })],
  ["already queued for this head", (pr) => pr.comments.push({ author: { login: `app/${BOT}` }, body: queueComment(SHA) })],
]) {
  test(`does not queue: ${label}`, () => {
    const pr = green();
    mutate(pr);
    assert.equal(decide(pr, required, BOT).queue, false);
  });
}

test("a queue comment for an older head does not block a new head", () => {
  const pr = green();
  pr.comments.push({ author: { login: `app/${BOT}` }, body: queueComment("old") });
  assert.equal(decide(pr, required, BOT).queue, true);
});

test("the queue comment starts with the Mergify command and carries the marker", () => {
  const body = queueComment(SHA);
  assert.ok(body.startsWith("@mergifyio queue\n"));
  assert.ok(body.includes(markerFor(SHA)));
});

test("an empty required-check list is rejected by the protocol", () => {
  assert.ok(required.length > 0);
});

test("a marker posted by someone other than the queue App is ignored", () => {
  const pr = green();
  pr.comments.push({ author: { login: "mallory" }, body: queueComment(SHA) });
  assert.equal(decide(pr, required, BOT).queue, true);
});

test("the App login matches in app/ and [bot] spellings", () => {
  for (const login of [`app/${BOT}`, `${BOT}[bot]`]) {
    const pr = green();
    pr.comments.push({ author: { login }, body: queueComment(SHA) });
    assert.equal(decide(pr, required, BOT).queue, false);
  }
});

test("decide fails closed without the queue App login", () => {
  assert.throws(() => decide(green(), required));
});

test("a plain user whose login equals the App slug cannot suppress queueing", () => {
  const pr = green();
  pr.comments.push({ author: { login: BOT }, body: queueComment(SHA) });
  assert.equal(decide(pr, required, BOT).queue, true);
});

test("a superseded cancelled run does not block when its replacement succeeded", () => {
  const pr = green();
  const name = required[0].name;
  pr.statusCheckRollup.unshift({ __typename: "CheckRun", name, status: "COMPLETED",
    conclusion: "CANCELLED", startedAt: "2026-01-01T00:00:00Z" });
  pr.statusCheckRollup.find((c, i) => i > 0 && c.name === name).startedAt = "2026-01-01T01:00:00Z";
  assert.equal(decide(pr, required, BOT).queue, true);
});

test("a newer failing run of a check still blocks after an older success", () => {
  const pr = green();
  const name = required[0].name;
  pr.statusCheckRollup[0].startedAt = "2026-01-01T00:00:00Z";
  pr.statusCheckRollup.push({ __typename: "CheckRun", name, status: "COMPLETED",
    conclusion: "FAILURE", startedAt: "2026-01-01T01:00:00Z" });
  assert.equal(decide(pr, required, BOT).queue, false);
});

test("a newer pending run of a check still blocks after an older success", () => {
  const pr = green();
  const name = required[0].name;
  pr.statusCheckRollup.push({ __typename: "CheckRun", name, status: "IN_PROGRESS",
    startedAt: "2026-01-01T01:00:00Z" });
  assert.equal(decide(pr, required, BOT).queue, false);
});

for (const startedAt of ["0001-01-01T00:00:00Z", null, undefined]) {
  test(`a queued re-run with startedAt=${startedAt} blocks after an older success`, () => {
    const pr = green();
    const name = required[0].name;
    pr.statusCheckRollup[0].startedAt = "2026-01-01T00:00:00Z";
    pr.statusCheckRollup.push({ __typename: "CheckRun", name, status: "QUEUED", startedAt });
    assert.equal(decide(pr, required, BOT).queue, false);
  });
}

test("a same-named failing job in another workflow is not hidden by a success", () => {
  const pr = green();
  const name = required[0].name;
  pr.statusCheckRollup[0].workflowName = "CI";
  pr.statusCheckRollup[0].startedAt = "2026-01-01T01:00:00Z";
  pr.statusCheckRollup.push({ __typename: "CheckRun", name, workflowName: "Other",
    status: "COMPLETED", conclusion: "FAILURE", startedAt: "2026-01-01T00:00:00Z" });
  assert.equal(decide(pr, required, BOT).queue, false);
});

test("rerun-ci only runs for a Dependabot-actor push, matching the signal job's gate", () => {
  const wf = readFileSync(new URL("../.github/workflows/dependabot-auto-queue.yml", import.meta.url), "utf8");
  const job = wf.slice(wf.indexOf("\n  rerun-ci:"));
  const guard = job.slice(job.indexOf("if:"), job.indexOf("runs-on:"));
  // A non-Dependabot push to a Dependabot PR runs `Dependabot push` successfully with the
  // signal job skipped, so no artifact exists; rerun-ci must not start for it.
  assert.match(guard, /github\.event\.workflow_run\.actor\.login == 'dependabot\[bot\]'/);
  const signal = readFileSync(new URL("../.github/workflows/dependabot-push.yml", import.meta.url), "utf8");
  assert.match(signal, /github\.actor == 'dependabot\[bot\]'/);
});
