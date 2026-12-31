// The CI tiers (#4660): which jobs run for a draft, a ready PR, a Mergify batch
// and a push, and that a draft's skipped results can never satisfy the merge
// gate. Evaluates the real `if`, `name` and output expressions of the workflows.
import assert from "node:assert/strict";
import { test } from "node:test";
import { gateFailures } from "./ci-needs-gate.mjs";
import { readMergeGates } from "./merge-gates.mjs";

const { protocol, workflow, workflows, mergify } = readMergeGates();
const GATE = "merge-gates (CI job classification)";
const DRAFT_GATE = "merge-gates (draft, quick checks only)";
const PARITY = workflows["parity-camunda-daily.yml"];

/** Evaluate a GitHub expression (the subset these workflows use). */
function evaluate(source, context) {
  const text = String(source).trim();
  const inner = text.match(/^\$\{\{([\s\S]*)\}\}$/)?.[1] ?? text;
  const js = inner.replace(
    /'(?:[^']|'')*'|[A-Za-z_][\w-]*(?:\.(?:[\w-]+|\*))*(\s*\()?/g,
    (token, call) =>
      token.startsWith("'")
        ? JSON.stringify(token.slice(1, -1).replaceAll("''", "'"))
        : call
          ? `fn.${token}`
          : /^(true|false|null)$/.test(token)
            ? token
            : `get(${JSON.stringify(token)})`,
  );
  const get = (path) =>
    path
      .split(".")
      .reduce(
        (value, key) =>
          key === "*"
            ? (value ?? [])
            : Array.isArray(value)
              ? value.map((item) => item[key])
              : value?.[key],
        context,
      ) ?? "";
  const results = Object.values(context.needs ?? {}).map((n) => n.result);
  const fn = {
    always: () => true,
    cancelled: () => false,
    failure: () => results.includes("failure"),
    success: () => results.every((r) => r === "success"),
    startsWith: (a, b) => String(a).startsWith(b),
    contains: (a, b) => a.includes(b),
  };
  return new Function("get", "fn", `return (${js});`)(get, fn);
}

const filters = Object.keys(workflow.jobs.changes.outputs)
  .map((name) => name.replace(/^quick_/, ""))
  .filter((name) => name !== "full");

/**
 * Run ci.yml for an event with every path filter matching (unless `changed`
 * narrows it) and every job that runs succeeding, unless listed in `failing`
 * or given another result in `results`.
 * Returns job id -> `{ name, result }`.
 */
function runCi(github, { changed = filters, failing = [], results = {} } = {}) {
  const done = {};
  const outcome = (id) => {
    if (done[id]) return done[id];
    const job = workflow.jobs[id];
    const needs = Object.fromEntries(
      [job.needs ?? []].flat().map((need) => [need, outcome(need)]),
    );
    const context = { github, needs, vars: {} };
    const condition = String(job.if ?? "true");
    const runs =
      (/\b(always|failure|cancelled|success)\(\)/.test(condition) ||
        Object.values(needs).every((n) => n.result === "success")) &&
      Boolean(evaluate(condition, context));
    let result = runs ? "success" : "skipped";
    if (runs && failing.includes(id)) result = "failure";
    result = results[id] ?? result;
    const step = job.steps?.find((s) =>
      /node scripts\/ci-needs-gate\.mjs/.test(s.run ?? ""),
    );
    if (runs && step) {
      assert.equal(step.env.NEEDS, "${{ toJSON(needs) }}");
      const args = step.run.trim().split(/\s+/).slice(2);
      if (gateFailures(JSON.stringify(needs), args).length)
        result = "failure";
    }
    // An inline guard on a needed job's result (`determinism`).
    const guard = (s) =>
      /\bneeds\./.test(s.if ?? "") && /^exit 1\s*$/m.test(s.run ?? "");
    if (runs && job.steps?.some((s) => guard(s) && evaluate(s.if, context)))
      result = "failure";
    const name = String(job.name ?? id);
    done[id] = {
      result,
      name: /^\$\{\{[^}]*\}\}$/.test(name) ? evaluate(name, context) : name,
      outputs: id === "changes" ? changesOutputs(github, changed) : {},
    };
    return done[id];
  };
  for (const id of Object.keys(workflow.jobs)) outcome(id);
  return done;
}

function changesOutputs(github, changed) {
  const { outputs, steps } = workflow.jobs.changes;
  const tier = steps.find((s) => s.id === "tier");
  const env = Object.fromEntries(
    Object.entries(tier.env).map(([k, v]) => [
      k,
      String(evaluate(v, { github })),
    ]),
  );
  const written = Object.fromEntries(
    [...tier.run.matchAll(/echo "(\w+)=\$(\w+)"/g)].map(([, key, name]) => [
      key,
      env[name],
    ]),
  );
  const filter = Object.fromEntries(
    [...filters, "enginedocs"].map((f) => [f, String(changed.includes(f))]),
  );
  const context = {
    steps: { tier: { outputs: written }, filter: { outputs: filter } },
  };
  return Object.fromEntries(
    Object.entries(outputs).map(([k, v]) => [k, String(evaluate(v, context))]),
  );
}

const pr = (action, { draft = false, head = "feat/x", labels = [] } = {}) => ({
  event_name: "pull_request",
  head_ref: head,
  ref: "refs/pull/1/merge",
  event: {
    action,
    pull_request: {
      number: 1,
      draft,
      labels: labels.map((name) => ({ name })),
    },
  },
});
const batch = pr("opened", {
  draft: true,
  head: "mergify/merge-queue/0123456789",
});
const push = { event_name: "push", ref: "refs/heads/main", event: {} };

const ran = (jobs) =>
  Object.keys(jobs).filter((id) => jobs[id].result !== "skipped");

/** Required checks not in an accepted conclusion; the newest run of a name wins. */
function blocking(...runs) {
  const checks = new Map();
  for (const jobs of runs)
    for (const { name, result } of Object.values(jobs)) checks.set(name, result);
  return protocol.requiredChecks
    .filter((c) => !c.acceptedConclusions.includes(checks.get(c.name)))
    .map((c) => c.name);
}

// `schemas`, `nano-coder-docs-live` and `website-snippet` have no `if`: always-on.
const QUICK = [
  "changes",
  "fmt",
  "intermittent-tests-gate",
  "merge-gates",
  "nano-coder-docs-live",
  "schemas",
  "server-build",
  "server-clippy",
  "website-snippet",
  "workflow-guards",
];
const parityRuns = (github) =>
  Object.values(PARITY.jobs).map((job) =>
    Boolean(evaluate(job.if, { github })),
  );

test("an ordinary draft runs only the quick checks", () => {
  for (const action of ["opened", "reopened"]) {
    const jobs = runCi(pr(action, { draft: true }));
    assert.deepEqual(ran(jobs).sort(), QUICK);
  }
});

test("a ready PR runs the full suite, without the batch-only suites", () => {
  const suite = Object.keys(workflow.jobs).filter(
    (id) => id !== "upgrade-harness",
  );
  for (const action of ["opened", "reopened", "ready_for_review"]) {
    const jobs = runCi(pr(action));
    assert.deepEqual(ran(jobs), suite, action);
    assert.deepEqual(blocking(jobs), [], action);
    assert.deepEqual(parityRuns(pr(action)), [false, false], action);
  }
});

test("a Mergify batch draft runs the full suite, harness and live parity", () => {
  const jobs = runCi(batch);
  assert.deepEqual(ran(jobs), Object.keys(workflow.jobs));
  assert.deepEqual(blocking(jobs), []);
  assert.deepEqual(parityRuns(batch), [true, true]);
});

test("a push to main runs the full suite", () => {
  const jobs = runCi(push);
  assert.deepEqual(
    Object.keys(workflow.jobs).filter((id) => !ran(jobs).includes(id)),
    ["intermittent-tests-gate", "upgrade-harness"],
  );
  assert.equal(jobs["merge-gates"].name, GATE);
  assert.deepEqual(parityRuns(push), [true, true]);
});

test("the workflows listen to the events the tiers rely on", () => {
  for (const wf of [workflow, PARITY])
    assert.deepEqual(wf.on.pull_request.types, [
      "opened",
      "reopened",
      "ready_for_review",
    ]);
  assert.deepEqual(workflow.on.push.branches, ["main"]);
  // A pending or running run is never cancelled on a live head (#2768).
  assert.match(workflow.concurrency.group, /github\.run_id/);
  assert.match(PARITY.concurrency.group, /github\.run_id/);
});

test("a draft's skipped results cannot satisfy the merge gate", () => {
  const draft = runCi(pr("opened", { draft: true }));
  assert.equal(draft["merge-gates"].name, DRAFT_GATE);
  assert.equal(draft["merge-gates"].result, "success");
  // Every other required check passes or is skipped, so this one alone blocks:
  // on the draft, and after it is marked ready, until the full run reports.
  assert.deepEqual(blocking(draft), [GATE]);
  // Even a draft that touches nothing the filters match stays blocked.
  assert.deepEqual(
    blocking(runCi(pr("opened", { draft: true }), { changed: [] })),
    [GATE],
  );

  // The full run on the same head supersedes it, for better or worse.
  const ready = pr("ready_for_review");
  assert.deepEqual(blocking(draft, runCi(ready)), []);
  const partial = runCi(ready);
  delete partial["merge-gates"];
  assert.deepEqual(blocking(draft, partial), [GATE], "full run in progress");
  const red = runCi(ready, { failing: ["engine-core"] });
  assert.ok(blocking(draft, red).includes(GATE));
  // A later draft run on that head skips the red job but not the red gate.
  assert.deepEqual(blocking(red, draft), [GATE]);
});

test("the gate fails when any required job, the guards or `changes` fails", () => {
  const jobs = workflow.jobs;
  const required = protocol.requiredChecks
    .filter(({ name }) => name !== GATE)
    .map(({ name }) => Object.keys(jobs).find((id) => jobs[id].name === name));
  for (const id of [...required, "changes", "workflow-guards"]) {
    const result = runCi(batch, { failing: [id] })["merge-gates"].result;
    assert.equal(result, "failure", id);
  }
  // `needs` and the script's arguments name the same jobs.
  const gate = jobs["merge-gates"];
  const args = gate.steps.at(-1).run.trim().split(/\s+/).slice(2);
  assert.deepEqual(
    args.map((a) => a.replace(/\?$/, "")),
    gate.needs,
  );
  // `changes` dying before the tier is known fails under the required name.
  const context = { needs: { changes: { result: "failure", outputs: {} } } };
  assert.equal(evaluate(gate.name, context), GATE);
});

// Jobs that may fail without blocking a merge. Both depend on something outside
// the repository; optionalChecks in AGENTS.md gives each reason.
const NON_BLOCKING = ["nano-coder-docs-live", "parity-runtime"];

test("every ci.yml job fails the gate when it fails, unless exempt (#5021)", () => {
  const passing = Object.keys(workflow.jobs).filter(
    (id) =>
      runCi(batch, { failing: [id] })["merge-gates"].result !== "failure",
  );
  assert.deepEqual(passing.sort(), NON_BLOCKING);
});

test("no blocking job fetches the live nano-coder docs (#5021)", () => {
  const live = Object.entries(workflow.jobs)
    .filter(([, job]) =>
      job.steps?.some(
        (s) =>
          (/website\/build\.mjs/.test(s.run ?? "") &&
            s.env?.NANO_CODER_DOCS_OFFLINE !== "1") ||
          (s.uses === "./.github/actions/site-build" &&
            s.with?.["nano-coder-docs-offline"] !== "true"),
      ),
    )
    .map(([id]) => id);
  assert.deepEqual(live, ["nano-coder-docs-live"]);
});

test("the server gates fail unless every test shard succeeds (#4882)", () => {
  // A matrix job's result covers all its legs: one leg that fails or times out
  // makes it `failure`, one that is cancelled makes it `cancelled`.
  for (const event of [pr("ready_for_review"), batch, push])
    for (const result of ["failure", "cancelled", "skipped"]) {
      const jobs = runCi(event, { results: { "server-test": result } });
      assert.equal(jobs.server.result, "failure", result);
      assert.equal(jobs["merge-gates"].result, "failure", result);
    }
});

test("a failing upgrade harness blocks a batch; its absence does not block a PR", () => {
  const red = runCi(batch, { failing: ["upgrade-harness"] });
  assert.deepEqual(blocking(red), [GATE]);
  assert.equal(
    workflow.jobs["upgrade-harness"].uses,
    "./.github/workflows/upgrade-harness.yml",
  );

  const ordinary = runCi(pr("ready_for_review"));
  assert.equal(ordinary["upgrade-harness"].result, "skipped");
  assert.deepEqual(blocking(ordinary), []);
  // A batch that touches none of the harness's paths skips it and passes.
  const other = runCi(batch, { changed: ["console"] });
  assert.equal(other["upgrade-harness"].result, "skipped");
  assert.deepEqual(blocking(other), []);
});

test("Mergify always validates in a batch, so the harness cannot be bypassed", () => {
  // A merge condition absent from the queue conditions disables direct merges.
  for (const rule of mergify.queue_rules) {
    assert.ok(rule.merge_conditions?.includes(`check-success=${GATE}`));
    assert.ok(
      !JSON.stringify(rule.queue_conditions ?? []).includes("merge-gates"),
    );
  }
});

test("every harness leg fits Mergify's checks_timeout", () => {
  const jobs = Object.values(workflows["upgrade-harness.yml"].jobs);
  for (const rule of mergify.queue_rules) {
    const limit = Number(rule.checks_timeout.match(/^(\d+) ?min/)[1]);
    for (const job of jobs) {
      assert.equal(job.needs, undefined, "legs run in parallel");
      assert.ok(job["timeout-minutes"] < limit);
    }
  }
});

test("a label opts an ordinary PR in to each batch-only suite", () => {
  const harness = pr("ready_for_review", { labels: ["ci:upgrade-harness"] });
  assert.ok(ran(runCi(harness)).includes("upgrade-harness"));
  assert.deepEqual(parityRuns(harness), [false, false]);
  const parity = pr("ready_for_review", { labels: ["ci:parity-camunda"] });
  assert.ok(!ran(runCi(parity)).includes("upgrade-harness"));
  assert.deepEqual(parityRuns(parity), [true, true]);
});
