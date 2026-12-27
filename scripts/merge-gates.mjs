import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import yaml from "yaml";

const root = new URL("../", import.meta.url);
const githubActionsAppId = 15368;
const sorted = (values) => [...values].sort();

export function readMergeGates() {
  const agents = readFileSync(new URL("AGENTS.md", root), "utf8");
  const blocks = [...agents.matchAll(/```merge-protocol\s*\n([\s\S]*?)\n```/g)];
  assert.equal(
    blocks.length,
    1,
    "AGENTS.md must contain one canonical merge protocol",
  );
  const workflowsDir = new URL(".github/workflows/", root);
  const workflows = Object.fromEntries(
    readdirSync(workflowsDir)
      .filter((file) => /\.ya?ml$/.test(file))
      .sort()
      .map((file) => [
        file,
        yaml.parse(readFileSync(new URL(file, workflowsDir), "utf8")),
      ]),
  );
  return {
    protocol: JSON.parse(blocks[0][1]),
    workflow: workflows["ci.yml"],
    workflows,
    mergify: yaml.parse(readFileSync(new URL(".mergify.yml", root), "utf8")),
  };
}

/**
 * The check names a job can post: its `name` (else its id), or both branches of
 * a `${{ cond && 'A' || 'B' }}` name (#4660). Any other expression is returned
 * as written.
 */
export function jobCheckNames(id, job) {
  const name = job?.name ?? id;
  const branches = String(name).match(
    /^\$\{\{ [^'"|&]+(?:'[^']*')? && '([^']+)' \|\| '([^']+)' \}\}$/,
  );
  return branches ? [branches[1], branches[2]] : [name];
}

export function assertLocalGates({ protocol, workflow, workflows, mergify }) {
  const names = protocol.requiredChecks.map(({ name }) => name);
  assert.ok(names.length > 0, "The merge protocol must require CI checks");
  assert.equal(
    new Set(names).size,
    names.length,
    "Required checks must be unique",
  );
  const jobs = Object.entries(workflow.jobs);
  for (const { name, acceptedConclusions } of protocol.requiredChecks) {
    assert.ok(
      typeof name === "string" && name.trim() === name && name.length > 0,
    );
    assert.ok(
      !name.startsWith("@"),
      `${name} is interpreted as @app/check by Mergify`,
    );
    assert.equal(
      jobs.filter(([id, job]) => jobCheckNames(id, job).includes(name)).length,
      1,
      `Required check ${name} must identify exactly one CI job`,
    );
    assert.deepEqual(
      sorted(acceptedConclusions),
      ["skipped", "success"],
      `${name} must retain success-or-skipped enforcement`,
    );
  }
  assertEveryJobClassified({ protocol, workflow, workflows });
  const gates = mergify.merge_protections.filter(
    ({ name }) => name === "required CI checks",
  );
  assert.equal(
    gates.length,
    1,
    "Mergify must have one required CI checks gate",
  );
  assert.deepEqual(gates[0].if, ["base=main"]);
  const expected = protocol.requiredChecks.map(
    ({ name, acceptedConclusions }) =>
      sorted(
        acceptedConclusions.map((conclusion) => `check-${conclusion}=${name}`),
      ).join("\n"),
  );
  const actual = gates[0].success_conditions.map((condition) => {
    assert.deepEqual(Object.keys(condition), ["or"]);
    return sorted(condition.or).join("\n");
  });
  assert.deepEqual(
    sorted(actual),
    sorted(expected),
    "Mergify required checks must match AGENTS.md",
  );
}

/**
 * Whether a workflow runs on pull requests (and so posts check runs that a
 * merge orchestrator can see): `pull_request` or `pull_request_target`, in
 * any of the string, list or map trigger forms.
 */
export function runsOnPullRequests(workflow) {
  const on = workflow?.on ?? workflow?.true;
  const triggers =
    typeof on === "string"
      ? [on]
      : Array.isArray(on)
        ? on
        : Object.keys(on ?? {});
  return triggers.some(
    (t) => t === "pull_request" || t === "pull_request_target",
  );
}

/**
 * Every job of every pull-request workflow, as `{ workflow, name }` with the
 * check names (`jobCheckNames`). #3307 widened the classification from
 * ci.yml to these, since any of them posts a check on a PR. ci.yml is always
 * included, even when a fixture strips its triggers.
 */
export function pullRequestJobs({ workflow, workflows }) {
  const all = { ...(workflows ?? {}), "ci.yml": workflow };
  return Object.entries(all)
    .filter(([file, wf]) => file === "ci.yml" || runsOnPullRequests(wf))
    .flatMap(([file, wf]) =>
      Object.entries(wf.jobs ?? {}).flatMap(([id, job]) =>
        jobCheckNames(id, job).map((name) => ({ workflow: file, name })),
      ),
    );
}

const jobKey = ({ workflow = "ci.yml", name }) => `${workflow}: ${name}`;

/**
 * Every pull-request workflow job must be either a required check (ci.yml
 * only: requiredChecks name ci.yml jobs) or on the explicit optional allowlist
 * (`workflow` defaults to ci.yml), never both and never neither, so a new or
 * renamed job cannot be left non-required unnoticed (#3086, #3307). Optional
 * entries must name a live job and give a reason.
 */
export function assertEveryJobClassified({ protocol, workflow, workflows }) {
  const required = new Set(
    protocol.requiredChecks.map(({ name }) => jobKey({ name })),
  );
  const optional = protocol.optionalChecks ?? [];
  assert.ok(Array.isArray(optional), "optionalChecks must be an array");
  const optionalKeys = optional.map(jobKey);
  assert.equal(
    new Set(optionalKeys).size,
    optionalKeys.length,
    "Optional checks must be unique",
  );
  const jobKeys = pullRequestJobs({ workflow, workflows }).map(jobKey);
  for (const entry of optional) {
    const key = jobKey(entry);
    assert.ok(
      typeof entry.reason === "string" && entry.reason.trim().length > 0,
      `Optional check ${key} must state why it is not required`,
    );
    assert.ok(!required.has(key), `${key} is both required and optional`);
    assert.ok(
      jobKeys.includes(key),
      `Optional check ${key} names no pull-request workflow job (stale allowlist entry)`,
    );
  }
  const unclassified = jobKeys.filter(
    (key) => !required.has(key) && !optionalKeys.includes(key),
  );
  assert.deepEqual(
    unclassified,
    [],
    "Every pull-request workflow job must be in requiredChecks or optionalChecks (AGENTS.md merge-protocol)",
  );
}

export function requiredStatusChecks(protocol, current) {
  assert.equal(
    typeof current.strict,
    "boolean",
    "Expected a GitHub required-status-checks response",
  );
  return {
    strict: current.strict,
    checks: protocol.requiredChecks.map(({ name }) => ({
      context: name,
      app_id: githubActionsAppId,
    })),
  };
}

export function assertBranchProtection(protocol, current) {
  const expected = requiredStatusChecks(protocol, current);
  assert.ok(
    Array.isArray(current.checks),
    "Branch protection response must contain a checks array",
  );
  const identities = (checks) =>
    sorted(checks.map(({ context, app_id }) => `${app_id}:${context}`));
  assert.deepEqual(
    identities(current.checks),
    identities(expected.checks),
    "Live branch protection must match AGENTS.md and be pinned to GitHub Actions",
  );
}

if (
  process.argv[1] &&
  resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  const [mode, path, ...extra] = process.argv.slice(2);
  assert.ok(
    extra.length === 0 &&
      ((mode === undefined && path === undefined) ||
        (["--check-protection", "--protection-update"].includes(mode) && path)),
    "Usage: node scripts/merge-gates.mjs [--check-protection|--protection-update FILE]",
  );
  const config = readMergeGates();
  assertLocalGates(config);
  if (mode) {
    const current = JSON.parse(readFileSync(path, "utf8"));
    if (mode === "--check-protection") {
      assertBranchProtection(config.protocol, current);
    } else {
      process.stdout.write(
        `${JSON.stringify(requiredStatusChecks(config.protocol, current), null, 2)}\n`,
      );
    }
  }
}
