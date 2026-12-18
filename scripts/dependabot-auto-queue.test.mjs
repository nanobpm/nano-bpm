import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { MAX_QUEUES_PER_SHA, QUEUE_APP_LOGIN, decide, markerFor, queueComment, readRequiredChecks, rerunComment, sameJob } from "./dependabot-auto-queue.mjs";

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

// #2686: the queue comment was posted by the App, and Mergify rejected it with
// "Command disallowed due to command restrictions (sender-permission >= write)":
// a GitHub App is not a repository collaborator, so the default `queue`
// restriction never matches it and green Dependabot PRs sat unqueued. The
// Mergify config must let the queue App send `queue` while keeping the
// write-permission rule for everyone else.
test("Mergify lets the queue App send the queue command", () => {
  const mergify = readFileSync(new URL("../.mergify.yml", import.meta.url), "utf8");
  const start = mergify.search(/^commands_restrictions:\s*$/m);
  assert.notEqual(start, -1, ".mergify.yml must declare commands_restrictions");
  const rest = mergify.slice(start).split("\n").slice(1);
  const end = rest.findIndex((l) => /^\S/.test(l) && !l.startsWith("#"));
  const block = rest.slice(0, end === -1 ? rest.length : end).join("\n");
  const queue = block.slice(block.search(/^ {2}queue:\s*$/m));
  assert.match(block, /^ {2}queue:\s*$/m, "commands_restrictions.queue must be configured");
  assert.match(queue, /^\s*- sender-permission\s*>=\s*write\s*$/m);
  assert.match(queue, new RegExp(`^\\s*- sender\\s*=\\s*${QUEUE_APP_LOGIN.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}\\s*$`, "m"));
});

test("the queue App login names the App that mints the workflow token", () => {
  // The workflow comments as the App behind RELEASE_APP_ID; its bot login is
  // what Mergify sees as the command sender.
  assert.equal(QUEUE_APP_LOGIN, "nanobpm-release[bot]");
  const wf = readFileSync(new URL("../.github/workflows/dependabot-auto-queue.yml", import.meta.url), "utf8");
  assert.match(wf, /app-id: \$\{\{ vars\.RELEASE_APP_ID \}\}/);
});

// #2686: `gh pr view --json comments` reports an App's comments under the bare
// slug ("nanobpm-release"), which decide() rightly refuses to trust, so the
// per-SHA marker never matched and every green completion posted another queue
// comment. The workflow must read comments from the REST API, which reports the
// App as `<slug>[bot]`.
test("the queue job reads comment authors from the REST API, not gh pr view", () => {
  const wf = readFileSync(new URL("../.github/workflows/dependabot-auto-queue.yml", import.meta.url), "utf8");
  const job = wf.slice(wf.indexOf("\n  queue:"), wf.indexOf("\n  rerun-ci:"));
  const view = job.match(/gh pr view[^\n]*\n[^\n]*--json ([\w,]+)/);
  assert.ok(view, "queue job must call gh pr view --json");
  assert.ok(!view[1].split(",").includes("comments"), "comments must not come from gh pr view");
  assert.match(job, /gh api --paginate "repos\/\$REPO\/issues\/\$pr\/comments"/);
  assert.match(job, /author: \{login: \.user\.login\}/);
});

test("a REST-sourced App marker suppresses a second queue comment", () => {
  const pr = green();
  pr.comments = [{ author: { login: "nanobpm-release[bot]" }, body: queueComment(SHA) }];
  assert.equal(decide(pr, required, "nanobpm-release").queue, false);
});

// #3089: a cancelled superseded workflow run poisoned the decision. Its jobs
// stay in statusCheckRollup, and a job that exists only in the cancelled run
// (the unexpanded matrix placeholder `Build ${{ matrix.asset }}`) was never
// replaced by a newer same-named success, so green PRs sat unqueued. The
// fixtures are the real "Publish c8ctl binaries" rollup entries of
// https://github.com/nanobpm/nano-bpm/pull/2784 and
// https://github.com/nanobpm/nano-bpm/pull/2783.
// The supersession tests below exercise run/attempt bookkeeping on synthetic,
// non-required job names, so they let every check gate (#3193).
const GATE_ALL = { gate: () => true };
const fixture = (n) => JSON.parse(readFileSync(
  new URL(`./fixtures/dependabot-auto-queue/pr-${n}-publish-runs.json`, import.meta.url), "utf8"));

test("#2784: a cancelled run superseded by a green run of the same workflow does not block", () => {
  const pr = green();
  pr.statusCheckRollup.push(...fixture(2784));
  assert.deepEqual(decide(pr, required, BOT, GATE_ALL), { queue: true, reason: "all required checks green" });
});

test("#2783: only the latest run's own cancelled jobs block, not the superseded run's", () => {
  // The later run was itself cancelled (darwin builds), so the PR stays red,
  // but the superseded run's placeholder job is no longer what blocks it.
  const pr = green();
  pr.statusCheckRollup.push(...fixture(2783));
  const d = decide(pr, required, BOT, GATE_ALL);
  assert.equal(d.queue, false);
  assert.doesNotMatch(d.reason, /matrix\.asset/);
  assert.match(d.reason, /darwin-arm64/);
});

const job = (run, name, conclusion, status = "COMPLETED") => ({
  __typename: "CheckRun", workflowName: "Publish", name, status, conclusion,
  startedAt: "2026-01-01T00:00:00Z",
  detailsUrl: `https://github.com/o/r/actions/runs/${run}/job/${run}0${name.length}`,
});

test("guard: a cancelled duplicate run plus a successful run decides queue", () => {
  const pr = green();
  pr.statusCheckRollup.push(job(1, "only-in-cancelled", "CANCELLED"), job(1, "build", "CANCELLED"),
    job(2, "build", "SUCCESS"), job(2, "renamed", "SUCCESS"));
  assert.equal(decide(pr, required, BOT, GATE_ALL).queue, true);
});

for (const [label, later] of [
  ["the later run failed", [job(2, "build", "FAILURE")]],
  ["the later run is still running", [job(2, "build", null, "IN_PROGRESS")]],
  ["the later run was itself cancelled", [job(2, "build", "CANCELLED")]],
]) {
  test(`a cancelled run still blocks when ${label}`, () => {
    const pr = green();
    pr.statusCheckRollup.push(job(1, "only-in-cancelled", "CANCELLED"), ...later);
    assert.equal(decide(pr, required, BOT, GATE_ALL).queue, false);
  });
}

test("a green run of another workflow does not supersede a cancelled run", () => {
  const pr = green();
  pr.statusCheckRollup.push(job(1, "only-in-cancelled", "CANCELLED"),
    { ...job(2, "build", "SUCCESS"), workflowName: "Other" });
  assert.equal(decide(pr, required, BOT, GATE_ALL).queue, false);
});

test("an older green run does not supersede a newer cancelled run", () => {
  const pr = green();
  pr.statusCheckRollup.push(job(2, "only-in-cancelled", "CANCELLED"), job(1, "build", "SUCCESS"));
  assert.equal(decide(pr, required, BOT, GATE_ALL).queue, false);
});

// #3089: nothing re-evaluated a PR whose last evaluation skipped. The same
// queue job (and so the same decide()) must also run on a schedule over every
// open Dependabot PR — shared, not a second implementation.
test("the queue job also sweeps open Dependabot PRs on a schedule", () => {
  const wf = readFileSync(new URL("../.github/workflows/dependabot-auto-queue.yml", import.meta.url), "utf8");
  // #3179: the cron lives in a schedule-only caller; this workflow is called.
  const sweep = readFileSync(new URL("../.github/workflows/dependabot-auto-queue-sweep.yml", import.meta.url), "utf8");
  assert.match(sweep, /^ {2}schedule:\s*\n\s*- cron: "[^"]+"/m);
  // #3179: GitHub lags this repo's crons by 15h+ and dropped every hourly
  // slot, so the sweep must not depend on cron alone: every push to main
  // (each merge) also fires it.
  assert.match(sweep, /^ {2}push:\s*\n\s*branches: \[main\]/m);
  assert.match(sweep, /uses: \.\/\.github\/workflows\/dependabot-auto-queue\.yml/);
  assert.match(sweep, /secrets: inherit/);
  assert.match(wf, /^ {2}workflow_call:/m);
  assert.doesNotMatch(wf, /^ {2}schedule:/m);
  const job = wf.slice(wf.indexOf("\n  queue:"), wf.indexOf("\n  rerun-ci:"));
  const guard = job.slice(job.indexOf("if:"), job.indexOf("runs-on:"));
  assert.match(guard, /github\.event_name == 'schedule'/);
  assert.match(guard, /github\.event_name == 'push'/);
  assert.match(job, /gh pr list -R "\$REPO" --author "app\/dependabot" --base main --state open/);
  assert.equal(wf.match(/node scripts\/dependabot-auto-queue\.mjs pr\.json\)/g).length, 1);
  // Sweep and per-PR runs must serialize in ONE group, or they race past the
  // per-SHA marker check and both post a queue comment.
  const groups = [...job.matchAll(/^\s*group:\s*(.+)$/gm)].map((m) => m[1].trim());
  assert.deepEqual(groups, ["dependabot-auto-queue"]);
});

test("an older run's late-starting success does not hide the newest run's failure", () => {
  const pr = green();
  const at = (c, t) => ({ ...c, startedAt: t });
  pr.statusCheckRollup.push(
    at(job(1, "build", "CANCELLED"), "2026-01-01T00:00:00Z"),
    at(job(2, "build", "SUCCESS"), "2026-01-01T00:10:00Z"),
    at(job(3, "build", "FAILURE"), "2026-01-01T00:05:00Z"));
  const d = decide(pr, required, BOT, GATE_ALL);
  assert.equal(d.queue, false);
  assert.match(d.reason, /failing: build/);
});

test("a later rerun of an older run id that fails is not hidden by a newer id's success", () => {
  const pr = green();
  const at = (c, t) => ({ ...c, startedAt: t });
  pr.statusCheckRollup.push(
    at(job(2, "build", "SUCCESS"), "2026-01-01T00:05:00Z"),
    at(job(1, "build", "FAILURE"), "2026-01-01T00:10:00Z"));
  const d = decide(pr, required, BOT, GATE_ALL);
  assert.equal(d.queue, false);
  assert.match(d.reason, /failing: build/);
});

test("a later rerun of an older run id that passes supersedes a newer id's failure only when orders agree", () => {
  const pr = green();
  const at = (c, t) => ({ ...c, startedAt: t });
  pr.statusCheckRollup.push(
    at(job(1, "build", "FAILURE"), "2026-01-01T00:00:00Z"),
    at(job(2, "build", "SUCCESS"), "2026-01-01T00:10:00Z"));
  assert.equal(decide(pr, required, BOT, GATE_ALL).queue, true);
});

// #3089 review: a rerun keeps its original run id, so a later rerun of an
// older run must not be dropped as "superseded" before recency is judged.
test("a later rerun of an older run that fails one job and cancels another blocks", () => {
  const pr = green();
  const at = (c, t) => ({ ...c, startedAt: t });
  pr.statusCheckRollup.push(
    at(job(200, "build", "SUCCESS"), "2026-01-01T00:05:00Z"),
    at(job(200, "upload", "SUCCESS"), "2026-01-01T00:05:00Z"),
    at(job(100, "build", "FAILURE"), "2026-01-01T00:10:00Z"),
    at(job(100, "upload", "CANCELLED"), "2026-01-01T00:10:00Z"));
  assert.equal(decide(pr, required, BOT, GATE_ALL).queue, false);
});

test("a later cancelled-only rerun of an older run is not discarded", () => {
  const pr = green();
  const at = (c, t) => ({ ...c, startedAt: t });
  pr.statusCheckRollup.push(
    at(job(200, "build", "SUCCESS"), "2026-01-01T00:05:00Z"),
    at(job(100, "build", "CANCELLED"), "2026-01-01T00:10:00Z"));
  assert.equal(decide(pr, required, BOT, GATE_ALL).queue, false);
});

test("the decision does not depend on rollup entry order (every permutation)", () => {
  const at = (c, t) => ({ ...c, startedAt: t });
  const entries = [
    at(job(1, "build", "FAILURE"), "2026-01-01T00:10:00Z"),
    at(job(2, "build", "SUCCESS"), "2026-01-01T00:20:00Z"),
    at(job(3, "build", "SUCCESS"), "2026-01-01T00:05:00Z"),
  ];
  const perms = (xs) => xs.length <= 1 ? [xs]
    : xs.flatMap((x, i) => perms([...xs.slice(0, i), ...xs.slice(i + 1)]).map((p) => [x, ...p]));
  const results = new Set(perms(entries).map((p) => {
    const pr = green();
    pr.statusCheckRollup.push(...p);
    return JSON.stringify(decide(pr, required, BOT, GATE_ALL));
  }));
  assert.equal(results.size, 1);
  // Run 2 dominates run 1 (larger id, later start); run 3 is ambiguous with
  // both but passes, so the kept set is all green.
  assert.equal(JSON.parse([...results][0]).queue, true);
});

test("an ambiguous failure is kept regardless of entry order", () => {
  const at = (c, t) => ({ ...c, startedAt: t });
  for (const order of [[0, 1], [1, 0]]) {
    const e = [at(job(1, "build", "FAILURE"), "2026-01-01T00:10:00Z"),
      at(job(3, "build", "SUCCESS"), "2026-01-01T00:05:00Z")];
    const pr = green();
    pr.statusCheckRollup.push(...order.map((i) => e[i]));
    assert.equal(decide(pr, required, BOT, GATE_ALL).queue, false);
  }
});

test("a staggered later run does not hide a failed rerun of an older run", () => {
  const pr = green();
  const at = (c, s, e) => ({ ...c, startedAt: s, completedAt: e });
  pr.statusCheckRollup.push(
    at(job(200, "build", "SUCCESS"), "2026-01-01T00:05:00Z", "2026-01-01T00:06:00Z"),
    at(job(200, "upload", "SUCCESS"), "2026-01-01T00:20:00Z", "2026-01-01T00:21:00Z"),
    at(job(100, "build", "FAILURE"), "2026-01-01T00:10:00Z", "2026-01-01T00:10:30Z"),
    at(job(100, "upload", "CANCELLED"), "2026-01-01T00:11:00Z", "2026-01-01T00:11:30Z"));
  const d = decide(pr, required, BOT, GATE_ALL);
  assert.equal(d.queue, false);
  assert.match(d.reason, /failing: .*build/);
});

test("a successful same-id rerun with different job names supersedes the cancelled attempt", () => {
  const pr = green();
  const at = (c, s, e) => ({ ...c, startedAt: s, completedAt: e });
  pr.statusCheckRollup.push(
    at(job(100, "Build ${{ matrix.asset }}", "CANCELLED"), "2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z"),
    at(job(100, "Build linux", "SUCCESS"), "2026-01-01T01:00:00Z", "2026-01-01T01:05:00Z"),
    at(job(100, "Build darwin", "SUCCESS"), "2026-01-01T01:00:00Z", "2026-01-01T01:06:00Z"));
  assert.deepEqual(decide(pr, required, BOT, GATE_ALL), { queue: true, reason: "all required checks green" });
});

test("a failed later attempt of the same run id still blocks", () => {
  const pr = green();
  const at = (c, s, e) => ({ ...c, startedAt: s, completedAt: e });
  pr.statusCheckRollup.push(
    at(job(100, "Build ${{ matrix.asset }}", "CANCELLED"), "2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z"),
    at(job(100, "Build linux", "FAILURE"), "2026-01-01T01:00:00Z", "2026-01-01T01:05:00Z"));
  const d = decide(pr, required, BOT, GATE_ALL);
  assert.equal(d.queue, false);
  assert.match(d.reason, /failing: Build linux/);
});

test("a needs-chain job after a cancelled job is the same attempt, not a rerun", () => {
  const pr = green();
  const at = (c, s, e) => ({ ...c, startedAt: s, completedAt: e });
  pr.statusCheckRollup.push(
    at(job(100, "build", "CANCELLED"), "2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z"),
    at(job(100, "report", "SUCCESS"), "2026-01-01T00:02:00Z", "2026-01-01T00:03:00Z"));
  const d = decide(pr, required, BOT, GATE_ALL);
  assert.equal(d.queue, false);
  assert.match(d.reason, /cancelled: build/);
});

test("sameJob matches an unexpanded matrix placeholder to its expansions only", () => {
  assert.equal(sameJob("Build ${{ matrix.asset }}", "Build linux"), true);
  assert.equal(sameJob("Build linux", "Build ${{ matrix.asset }}"), true);
  assert.equal(sameJob("Build ${{ matrix.asset }}", "Report"), false);
  assert.equal(sameJob("a.b", "axb"), false);
});

test("a same-id partial rerun keeps an unreplaced failure of the earlier attempt", () => {
  const pr = green();
  const at = (c, s, e) => ({ ...c, startedAt: s, completedAt: e });
  pr.statusCheckRollup.push(
    at(job(100, "Build linux", "FAILURE"), "2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z"),
    at(job(100, "Build darwin", "CANCELLED"), "2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z"),
    at(job(100, "Build darwin", "SUCCESS"), "2026-01-01T01:00:00Z", "2026-01-01T01:05:00Z"));
  const d = decide(pr, required, BOT, GATE_ALL);
  assert.equal(d.queue, false);
  assert.match(d.reason, /failing: Build linux/);
});

test("a same-id partial rerun keeps an unreplaced cancellation of the earlier attempt", () => {
  const pr = green();
  const at = (c, s, e) => ({ ...c, startedAt: s, completedAt: e });
  pr.statusCheckRollup.push(
    at(job(100, "Build linux", "CANCELLED"), "2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z"),
    at(job(100, "Build darwin", "CANCELLED"), "2026-01-01T00:00:00Z", "2026-01-01T00:01:00Z"),
    at(job(100, "Build darwin", "SUCCESS"), "2026-01-01T01:00:00Z", "2026-01-01T01:05:00Z"));
  const d = decide(pr, required, BOT, GATE_ALL);
  assert.equal(d.queue, false);
  assert.match(d.reason, /cancelled: Build linux/);
});

// #3156: the "already queued" marker must be read against the CURRENT merge
// queue state (Mergify's latest payload), not merely its existence.
const mergifyStatus = (state) => ({
  author: { login: "mergify[bot]" },
  body: `<!---\nDO NOT EDIT\n-*- Mergify Payload -*-\n${JSON.stringify({ version: 1, state })}\n-*- Mergify Payload End -*-\n-->\n`,
});
const queuedOnce = (state) => {
  const pr = green();
  pr.comments.push({ author: { login: `app/${BOT}` }, body: queueComment(SHA) });
  if (state) pr.comments.push(mergifyStatus(state));
  return pr;
};

test("re-queues a head that Mergify dequeued (#3156)", () => {
  assert.equal(decide(queuedOnce("dequeued"), required, BOT).queue, true);
});

for (const state of ["queued", "checking", "merged", null]) {
  test(`does not re-queue while the merge queue state is ${state ?? "unreported"} (#3156)`, () => {
    const d = decide(queuedOnce(state), required, BOT);
    assert.equal(d.queue, false);
    assert.match(d.reason, /already queued/);
  });
}

test("a dequeue reported BEFORE our latest queue comment does not re-queue (#3156)", () => {
  const pr = queuedOnce("dequeued");
  pr.comments.push({ author: { login: `app/${BOT}` }, body: queueComment(SHA) });
  assert.equal(decide(pr, required, BOT).queue, false);
});

test("a non-Mergify author cannot fake a dequeue (#3156)", () => {
  const pr = queuedOnce(null);
  pr.comments.push({ ...mergifyStatus("dequeued"), author: { login: "mallory" } });
  assert.equal(decide(pr, required, BOT).queue, false);
});

test("re-queues of one head are bounded so a genuinely failing PR cannot loop (#3156)", () => {
  const pr = green();
  for (let i = 0; i < MAX_QUEUES_PER_SHA; i++)
    pr.comments.push({ author: { login: `app/${BOT}` }, body: queueComment(SHA) }, mergifyStatus("dequeued"));
  const d = decide(pr, required, BOT);
  assert.equal(d.queue, false);
  assert.match(d.reason, /limit/);
});

// Defect-class guard (#3156): every "already did X" marker must be read
// against the current state of X. For each marker state, the decision is
// queue iff the latest Mergify state after it says the PR has left the queue.
test("guard: the queue marker never decides alone — current state decides (#3156)", () => {
  for (const state of [null, "queued", "checking", "dequeued", "merged"])
    assert.equal(decide(queuedOnce(state), required, BOT).queue, state === "dequeued", `state=${state}`);
});

// #3193: only the required checks (AGENTS.md merge-protocol, shared with branch
// protection and Mergify) gate, and a cancelled required check is re-run once.
const jobOf = (run, name) => BigInt(`${run}0${name.length}`);
const ci = (name, conclusion, run = 7, status = "COMPLETED") => ({
  __typename: "CheckRun", workflowName: "CI", name, status, conclusion,
  startedAt: "2026-01-01T00:00:00Z",
  detailsUrl: `https://github.com/o/r/actions/runs/${run}/job/${run}0${name.length}`,
});

test("#3193: a failed non-required check (cache warming) does not hold the queue", () => {
  const pr = green();
  pr.statusCheckRollup.push(ci("warm / warm zeebe-traces cache", "FAILURE"));
  assert.equal(decide(pr, required, BOT).queue, true);
});

test("#3193: a gated-off check (cancelled darwin dry run) does not hold the queue", () => {
  const pr = green();
  pr.statusCheckRollup.push(ci("Build darwin (PR dry run)", "CANCELLED", 8),
    ci("Build darwin (PR dry run)", "CANCELLED", 9));
  assert.equal(decide(pr, required, BOT).queue, true);
});

test("#3193: a pending non-required check does not hold the queue", () => {
  const pr = green();
  pr.statusCheckRollup.push({ __typename: "StatusContext", context: "ext", state: "PENDING" });
  assert.equal(decide(pr, required, BOT).queue, true);
});

test("#3193: a failed required check still blocks", () => {
  const pr = green();
  pr.statusCheckRollup[0] = ci(required[0].name, "FAILURE");
  const d = decide(pr, required, BOT);
  assert.equal(d.queue, false);
  assert.equal(d.rerun, undefined);
});

test("#3193: a cancelled-not-superseded required check is re-run once, not skipped or queued", () => {
  const pr = green();
  pr.statusCheckRollup[0] = ci(required[0].name, "CANCELLED", 42);
  const d = decide(pr, required, BOT);
  assert.equal(d.queue, false);
  assert.deepEqual(d.rerun, [jobOf(42, required[0].name)]);
});

test("#3193: a required check cancelled again after the re-run is held with an actionable reason", () => {
  const pr = green();
  pr.statusCheckRollup[0] = ci(required[0].name, "CANCELLED", 42);
  pr.comments.push({ author: { login: `${BOT}[bot]` }, body: rerunComment(SHA, [{ job: 42n, name: required[0].name }]) });
  const d = decide(pr, required, BOT);
  assert.equal(d.queue, false);
  assert.equal(d.rerun, undefined);
  assert.match(d.reason, /cancelled: .*re-run it by hand/);
});

test("#3193: a re-run marker for an older head or by another author does not use up the re-run", () => {
  const pr = green();
  pr.statusCheckRollup[0] = ci(required[0].name, "CANCELLED", 42);
  pr.comments.push({ author: { login: `${BOT}[bot]` }, body: rerunComment("old", [{ job: 1n, name: required[0].name }]) },
    { author: { login: "mallory" }, body: rerunComment(SHA, [{ job: 42n, name: required[0].name }]) });
  assert.deepEqual(decide(pr, required, BOT).rerun, [jobOf(42, required[0].name)]);
});

test("#3193: the queue job re-runs the cancelled runs and records the re-run marker", () => {
  const wf = readFileSync(new URL("../.github/workflows/dependabot-auto-queue.yml", import.meta.url), "utf8");
  assert.match(wf, /gh run rerun --job "\$job" -R "\$REPO"/);
  // Never `--failed`: it would also retry genuinely failed jobs (no CI
  // re-run-on-fail, AGENTS.md).
  assert.doesNotMatch(wf, /gh run rerun[^\n]*--failed/);
  // Reserve before requesting: the marker comment is posted (and must
  // succeed) before any `gh run rerun`, so an accepted rerun is never
  // unrecorded when the comment post fails.
  const reserve = wf.indexOf("--rerun-comment $jobs > body.md");
  const rerun = wf.indexOf('gh run rerun --job "$job"');
  assert.ok(reserve > 0 && rerun > reserve, "reservation precedes the rerun request");
  assert.match(wf.slice(reserve, rerun), /if ! gh pr comment[^\n]*; then\n[^\n]*\n\s*continue/);
  // workflow_call from the sweep grants only contents: read; a job-level
  // actions: write would fail the called workflow at startup.
  assert.doesNotMatch(wf, /actions: write/);
  // A refused rerun does not abort the loop (warned, reservation kept).
  assert.match(wf, /gh run rerun --job "\$job" -R "\$REPO" \|\|\n\s*echo "::warning::/);
});

test("#3193: several required checks cancelled in the same run re-run one job per sweep", () => {
  const pr = green();
  pr.statusCheckRollup[0] = ci(required[0].name, "CANCELLED", 7);
  pr.statusCheckRollup[1] = ci(required[1].name, "CANCELLED", 7);
  const d = decide(pr, required, BOT);
  assert.equal(d.queue, false);
  // GitHub refuses a second job rerun while the run's new attempt is queued.
  assert.deepEqual(d.rerun, [jobOf(7, required[0].name)]);
  // The first check's marker does not use up the sibling's allowance: once
  // that attempt has finished, the sibling is re-run next.
  pr.comments.push({ author: { login: `${BOT}[bot]` }, body: rerunComment(SHA, d.rerunChecks) });
  pr.statusCheckRollup[0] = ci(required[0].name, "SUCCESS", 7);
  const d2 = decide(pr, required, BOT);
  assert.deepEqual(d2.rerun, [jobOf(7, required[1].name)]);
  // GitHub may refuse the sibling (its job id is from a stale attempt). The
  // reservation was posted first, so the next sweep holds it with hand-rerun
  // guidance instead of resubmitting the ineligible job forever.
  pr.comments.push({ author: { login: `${BOT}[bot]` }, body: rerunComment(SHA, d2.rerunChecks) });
  const d3 = decide(pr, required, BOT);
  assert.equal(d3.rerun, undefined);
  assert.match(d3.reason, /re-run already requested once .*re-run it by hand/);
});

test("#3193: cancelled checks in different runs are re-run in the same sweep", () => {
  const pr = green();
  pr.statusCheckRollup[0] = ci(required[0].name, "CANCELLED", 7);
  pr.statusCheckRollup[1] = { ...ci(required[1].name, "CANCELLED", 8), workflowName: "Other" };
  assert.deepEqual(decide(pr, required, BOT).rerun, [jobOf(7, required[0].name), jobOf(8, required[1].name)]);
});

test("#3193: the held-check advice never suggests --failed", () => {
  const src = readFileSync(new URL("./dependabot-auto-queue.mjs", import.meta.url), "utf8");
  assert.doesNotMatch(src, /rerun --failed/);
});

test("#3193: a cancelled required check beside a failed non-required job re-runs only the cancelled job", () => {
  const pr = green();
  pr.statusCheckRollup[0] = ci(required[0].name, "CANCELLED", 7);
  pr.statusCheckRollup.push(ci("dap-adapter", "FAILURE", 7));
  const d = decide(pr, required, BOT);
  assert.deepEqual(d.rerun, [jobOf(7, required[0].name)]);
});

test("#3193: a cancelled check without a job id is held, not re-run", () => {
  const pr = green();
  pr.statusCheckRollup[0] = { ...ci(required[0].name, "CANCELLED", 7), detailsUrl: "https://github.com/o/r/actions/runs/7" };
  const d = decide(pr, required, BOT);
  assert.equal(d.rerun, undefined);
  assert.equal(d.queue, false);
});

// #3195: an older run re-run after a newer one keeps its id but starts later,
// so neither execution dominates and both stay. The re-run allowance is per
// (head SHA, check name), so only one of them — the newest — is re-run.
test("#3195: one check cancelled in two out-of-order runs is re-run once, newest run only", () => {
  const name = required[0].name;
  const older = { ...ci(name, "CANCELLED", 7), startedAt: "2026-01-01T00:05:00Z" }; // re-run of run 7
  const newer = { ...ci(name, "CANCELLED", 8), startedAt: "2026-01-01T00:01:00Z" };
  for (const order of [[older, newer], [newer, older]]) {
    const pr = green();
    pr.statusCheckRollup[0] = order[0];
    pr.statusCheckRollup.push(order[1]);
    const d = decide(pr, required, BOT);
    assert.equal(d.queue, false);
    assert.deepEqual(d.rerun, [jobOf(7, name)]);
    assert.deepEqual(d.rerunChecks.map((c) => c.name), [name]);
    // Across workflows too: the allowance is keyed by name, not by run.
    const pr2 = green();
    pr2.statusCheckRollup[0] = order[0];
    pr2.statusCheckRollup.push({ ...order[1], workflowName: order[1] === newer ? "Other" : "CI" });
    assert.equal(decide(pr2, required, BOT).rerun.length, 1);
  }
});
