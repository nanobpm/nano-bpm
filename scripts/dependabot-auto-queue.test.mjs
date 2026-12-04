import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { decide, markerFor, queueComment, readRequiredChecks } from "./dependabot-auto-queue.mjs";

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
  assert.deepEqual(decide(green(), required).queue, true);
});

test("skipped required checks are accepted", () => {
  const pr = green();
  pr.statusCheckRollup[0].conclusion = "SKIPPED";
  assert.equal(decide(pr, required).queue, true);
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
  ["already queued for this head", (pr) => pr.comments.push({ body: queueComment(SHA) })],
]) {
  test(`does not queue: ${label}`, () => {
    const pr = green();
    mutate(pr);
    assert.equal(decide(pr, required).queue, false);
  });
}

test("a queue comment for an older head does not block a new head", () => {
  const pr = green();
  pr.comments.push({ body: queueComment("old") });
  assert.equal(decide(pr, required).queue, true);
});

test("the queue comment starts with the Mergify command and carries the marker", () => {
  const body = queueComment(SHA);
  assert.ok(body.startsWith("@mergifyio queue\n"));
  assert.ok(body.includes(markerFor(SHA)));
});

test("an empty required-check list is rejected by the protocol", () => {
  assert.ok(required.length > 0);
});
