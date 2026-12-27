import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { posix } from "node:path";
import { test } from "node:test";
import yaml from "yaml";
import {
  assertBranchProtection,
  assertLocalGates,
  readMergeGates,
  requiredStatusChecks,
  runsOnPullRequests,
} from "./merge-gates.mjs";

const config = readMergeGates();
const { protocol } = config;

test("required check names cannot collide with Mergify app qualification", () => {
  for (const { name } of protocol.requiredChecks) {
    assert.ok(
      !name.startsWith("@"),
      `${name} is interpreted as @app/check by Mergify`,
    );
  }
});

test("CI and Mergify gates agree with the canonical protocol", () => {
  assertLocalGates(config);
});

test("guard rejects required-job renames, duplicates and missing jobs", () => {
  for (const change of ["rename", "duplicate", "remove"]) {
    const copy = structuredClone(config);
    const name = protocol.requiredChecks[0].name;
    const id = Object.keys(copy.workflow.jobs).find(
      (id) => copy.workflow.jobs[id].name === name,
    );
    assert.ok(id, `Fixture must contain the required CI job ${name}`);
    if (change === "rename") copy.workflow.jobs[id].name += " renamed";
    if (change === "duplicate")
      copy.workflow.jobs.duplicate = copy.workflow.jobs[id];
    if (change === "remove") delete copy.workflow.jobs[id];
    assert.throws(() => assertLocalGates(copy), /exactly one CI job/);
  }
});

test("guard rejects missing Mergify gates or lost skip tolerance", () => {
  for (const change of ["missing", "skip"]) {
    const copy = structuredClone(config);
    const gate = copy.mergify.merge_protections.find(
      ({ name }) => name === "required CI checks",
    );
    assert.ok(gate, "Fixture must contain the required CI checks gate");
    if (change === "missing") gate.success_conditions.pop();
    if (change === "skip") gate.success_conditions[0].or.pop();
    assert.throws(
      () => assertLocalGates(copy),
      /Mergify required checks must match/,
    );
  }
});

test("branch protection update derives all checks and preserves strictness", () => {
  for (const strict of [true, false]) {
    const body = requiredStatusChecks(protocol, { strict });
    assert.equal(body.strict, strict);
    assert.deepEqual(
      body.checks.map(({ context }) => context),
      protocol.requiredChecks.map(({ name }) => name),
    );
    assert.ok(body.checks.every(({ app_id }) => app_id === 15368));
    assertBranchProtection(protocol, {
      ...body,
      checks: [...body.checks].reverse(),
    });
  }
});

test("live drift guard rejects missing console gates, renamed checks and wrong publishers", () => {
  for (const change of ["console", "rename", "publisher", "extra"]) {
    const current = requiredStatusChecks(protocol, { strict: false });
    if (change === "console")
      current.checks = current.checks.filter(
        ({ context }) => !context.startsWith("console "),
      );
    if (change === "rename") current.checks[0].context += " renamed";
    if (change === "publisher") current.checks[0].app_id = -1;
    if (change === "extra")
      current.checks.push({ context: "unexpected", app_id: 15368 });
    assert.throws(
      () => assertBranchProtection(protocol, current),
      /Live branch protection must match/,
    );
  }
});

test("live drift guard diagnoses a missing or malformed checks array", () => {
  for (const checks of [undefined, null, {}]) {
    assert.throws(
      () => assertBranchProtection(protocol, { strict: false, checks }),
      /Branch protection response must contain a checks array/,
    );
  }
});

test("parity-coverage ratchet is a required merge gate (#1977)", () => {
  // #1944 merged with `parity-coverage (nano llvm-cov)` red because the job
  // was in neither branch protection nor the Mergify gate.
  assert.ok(
    protocol.requiredChecks.some(
      ({ name }) => name === "parity-coverage (nano llvm-cov)",
    ),
    "parity-coverage (nano llvm-cov) must be a required check",
  );
});

test("read-model wasm32 search-parity job is a required merge gate (#3086)", () => {
  // #2932 broke the read-model search parity while this job was optional, and
  // main stayed red for 12 hours (#3026).
  assert.ok(
    protocol.requiredChecks.some(
      ({ name }) => name === "engine-wasm (read-model wasm32 type-check)",
    ),
    "engine-wasm (read-model wasm32 type-check) must be a required check",
  );
});

test("guard rejects a CI job missing from both the required and optional lists (#3086)", () => {
  const added = structuredClone(config);
  added.workflow.jobs["brand-new"] = { name: "brand new (job)" };
  assert.throws(
    () => assertLocalGates(added),
    /requiredChecks or optionalChecks/,
  );

  const unnamed = structuredClone(config);
  unnamed.workflow.jobs["unnamed-job"] = {};
  assert.throws(
    () => assertLocalGates(unnamed),
    /requiredChecks or optionalChecks/,
  );

  const renamed = structuredClone(config);
  const optionalName = protocol.optionalChecks[0].name;
  const id = Object.keys(renamed.workflow.jobs).find(
    (id) => renamed.workflow.jobs[id].name === optionalName,
  );
  renamed.workflow.jobs[id].name += " renamed";
  assert.throws(() => assertLocalGates(renamed));

  const both = structuredClone(config);
  both.protocol.optionalChecks.push({
    name: protocol.requiredChecks[0].name,
    reason: "x",
  });
  assert.throws(() => assertLocalGates(both), /both required and optional/);

  const noReason = structuredClone(config);
  noReason.protocol.optionalChecks[0].reason = " ";
  assert.throws(() => assertLocalGates(noReason), /must state why/);
});

test("spec-app Urban App manifest job is a required merge gate (#3307)", () => {
  // Dependabot's #3291 merged with `spec-app (Urban App manifest)` red (stale
  // dist/) because the job was only on the optional allowlist; main went red.
  assert.ok(
    protocol.requiredChecks.some(
      ({ name }) => name === "spec-app (Urban App manifest)",
    ),
    "spec-app (Urban App manifest) must be a required check",
  );
});

test("guard classifies jobs of every pull-request workflow, not only ci.yml (#3307)", () => {
  const added = structuredClone(config);
  added.workflows["brand-new.yml"] = {
    on: { pull_request: { types: ["opened"] } },
    jobs: { probe: { name: "brand new (other workflow)" } },
  };
  assert.throws(
    () => assertLocalGates(added),
    /brand-new\.yml: brand new \(other workflow\)/,
  );
  for (const on of [
    "pull_request",
    ["pull_request_target"],
    { pull_request: null },
  ]) {
    const copy = structuredClone(config);
    copy.workflows["x.yml"] = { on, jobs: { j: {} } };
    assert.throws(() => assertLocalGates(copy), /x\.yml: j/);
  }
  // A workflow that never runs on pull requests posts no PR check.
  const scheduled = structuredClone(config);
  scheduled.workflows["cron.yml"] = {
    on: { schedule: [{ cron: "0 0 * * *" }] },
    jobs: { j: {} },
  };
  assertLocalGates(scheduled);
  // An optional entry is scoped to its workflow: a ci.yml entry does not
  // classify a same-named job elsewhere.
  const sameName = structuredClone(config);
  sameName.workflows["y.yml"] = {
    on: "pull_request",
    jobs: { j: { name: protocol.optionalChecks[0].name } },
  };
  assert.throws(() => assertLocalGates(sameName), /y\.yml: /);
});

test("the classification guard runs on every PR, behind no path filter (#3307)", () => {
  // A guard behind a path filter skips on exactly the PRs that need it (#3281).
  const name = "merge-gates (CI job classification)";
  const entry = Object.entries(config.workflow.jobs).filter(
    ([, job]) => job.name === name,
  );
  assert.equal(entry.length, 1, `ci.yml must have one ${name} job`);
  const [, job] = entry[0];
  assert.equal(job.needs, undefined, `${name} must not wait on a path filter`);
  assert.equal(job.if, undefined, `${name} must run on every event`);
  assert.ok(
    job.steps.some((step) =>
      /node --test merge-gates\.test\.mjs/.test(step.run ?? ""),
    ),
    `${name} must run scripts/merge-gates.test.mjs`,
  );
  assert.ok(
    protocol.requiredChecks.some((check) => check.name === name),
    `${name} must be a required check`,
  );
});

/** The `scripts/*.test.mjs` files that ci.yml-shaped `workflow` runs on pull requests. */
function testsRunOnPullRequests(workflow, makefile) {
  const files = new Set();
  const collect = (text, dir, followMake) => {
    for (const line of plainCommands(text)) {
      const [, args] =
        line.match(/^node --test((?: [\w./-]+\.test\.mjs)+)$/) ?? [];
      for (const arg of args?.trim().split(" ") ?? []) {
        const [, file] = posix.join(dir, arg).match(/^scripts\/([^/]+)$/) ?? [];
        if (file) files.add(file);
      }
      // A step may run a test through a make target: read that target's recipe.
      const [, target] = (followMake && line.match(/^make ([\w-]+)$/)) || [];
      const recipe =
        target &&
        makefile.match(new RegExp(`^${target}:.*\\n((?:\\t.*\\n)*)`, "m"))?.[1];
      if (recipe)
        collect(recipe.replace(/"\$\(PROJECT_ROOT\)\/([^"\n]+)"/g, "$1"), ".");
    }
  };
  for (const [id, job] of Object.entries(workflow.jobs)) {
    if (!jobRunsOnPullRequests(workflow, id)) continue;
    for (const step of job.steps ?? []) {
      if (step.if != null) continue;
      // A custom shell (e.g. `bash -n {0}`) may not execute the script.
      const shell =
        step.shell ?? job.defaults?.run?.shell ?? workflow.defaults?.run?.shell;
      if (shell != null && !["bash", "sh"].includes(shell)) continue;
      const dir =
        step["working-directory"] ??
        job.defaults?.run?.["working-directory"] ??
        workflow.defaults?.run?.["working-directory"] ??
        ".";
      collect(step.run ?? "", dir, true);
    }
  }
  return files;
}

/**
 * The leading lines of a script that are certain to execute as written. Fails
 * closed: comments are dropped, and reading stops at the first line with shell
 * syntax (quotes, pipes, `&&`, heredocs, continuations) or a control-flow or
 * directory-changing word, or at a `set`/`shopt` other than the allowed
 * `-e`/`-u`/`-x`/`-o pipefail` (any other form may turn on noexec), since later
 * lines may then be text, skipped, only parsed, or run elsewhere.
 */
function plainCommands(text) {
  const lines = text
    .split("\n")
    .map((line) => line.replace(/(^|\s)#.*$/, "").trim())
    .filter(Boolean);
  const end = lines.findIndex(
    (line) =>
      !/^[\w ./=:@-]+$/.test(line) ||
      /^(if|for|while|until|case|select|function|exit|exec|return|cd|pushd)\b/.test(
        line,
      ) ||
      (/(^|\s)(set|shopt)(\s|$)/.test(line) &&
        !/^set( -[eux]+| -[eux]*o pipefail)+$/.test(line)),
  );
  return end === -1 ? lines : lines.slice(0, end);
}

/**
 * Whether a job can run on a pull request. Fails closed: the only `if` it
 * accepts is a plain `a || b` list with a path-filter clause
 * (`needs.changes.outputs.<x> == 'true'`), and every job it needs must run too,
 * since a skipped dependency skips the job. A step with any `if` is not counted.
 */
function jobRunsOnPullRequests(workflow, id) {
  const job = workflow.jobs[id];
  if (!job) return false;
  if (job.if != null) {
    const condition = String(job.if).replace(/^\s*\$\{\{|\}\}\s*$/g, "");
    if (/&&|[()]/.test(condition)) return false;
    const pathFiltered = condition
      .split("||")
      .some((clause) =>
        /^needs\.changes\.outputs\.\w+ == 'true'$/.test(clause.trim()),
      );
    if (!pathFiltered) return false;
  }
  return [job.needs ?? []]
    .flat()
    .every((need) => jobRunsOnPullRequests(workflow, need));
}

test("every scripts/*.test.mjs is run by a pull-request CI job (#4526)", () => {
  assert.ok(runsOnPullRequests(config.workflow), "ci.yml must run on PRs");
  const makefile = readFileSync(
    new URL("../Makefile", import.meta.url),
    "utf8",
  );
  const executed = testsRunOnPullRequests(config.workflow, makefile);
  const tests = readdirSync(new URL(".", import.meta.url)).filter((file) =>
    file.endsWith(".test.mjs"),
  );
  assert.ok(tests.length > 0, "scripts/ must contain tests");
  assert.deepEqual(
    tests.filter((file) => !executed.has(file)),
    [],
    "add an unconditional step with a plain `node --test scripts/<file>` line to a ci.yml job that runs on PRs for each",
  );
});

test("a test behind a condition that keeps it off pull requests is not counted (#4526)", () => {
  const step = { run: "node --test scripts/a.test.mjs" };
  const filter = "needs.changes.outputs.code == 'true'";
  const counted = (job, others = {}) =>
    testsRunOnPullRequests(
      { jobs: { changes: {}, ...others, j: { steps: [step], ...job } } },
      "guard:\n\tnode --test scripts/a.test.mjs\n",
    ).has("a.test.mjs");

  assert.ok(counted({}));
  assert.ok(counted({ steps: [{ run: "make guard" }] }));
  assert.ok(
    counted({
      needs: "changes",
      if: `\${{ github.event_name == 'merge_group' || ${filter} }}`,
    }),
  );
  for (const condition of [
    false,
    "github.event_name == 'push'",
    "${{ github.event_name != 'pull_request' }}",
    `github.event_name == 'push' && ${filter}`,
    `(github.ref == 'x' || ${filter} || github.ref == 'y') && github.event_name == 'push'`,
  ])
    assert.ok(!counted({ if: condition }), `job if: ${condition}`);
  for (const condition of [false, "github.event_name == 'push'"]) {
    for (const run of [step.run, "make guard"])
      assert.ok(
        !counted({ steps: [{ run, if: condition }] }),
        `step if: ${condition}`,
      );
  }
  const pushOnly = { if: "github.event_name == 'push'" };
  assert.ok(!counted({ needs: ["changes", "up"] }, { up: pushOnly }));
});

test("a test that a script names but does not run is not counted (#4526)", () => {
  const command = "node --test scripts/a.test.mjs";
  const counted = (run, { recipe = command, ...step } = {}) =>
    testsRunOnPullRequests(
      { jobs: { j: { steps: [{ run, ...step }] } } },
      `guard:\n\t${recipe}\n`,
    ).has("a.test.mjs");

  for (const run of [
    command,
    `# why\nnpm ci --prefix scripts\n${command} # note`,
    "node --test scripts/b.test.mjs scripts/a.test.mjs",
    "make guard",
  ])
    assert.ok(counted(run), run);
  assert.ok(
    counted("make guard", {
      recipe: 'node --test "$(PROJECT_ROOT)/scripts/a.test.mjs"',
    }),
  );
  assert.ok(
    counted("node --test a.test.mjs", { "working-directory": "scripts" }),
  );
  assert.ok(
    counted("node --test ../scripts/a.test.mjs", {
      "working-directory": "console",
    }),
  );

  for (const run of [
    `# ${command}`,
    "node --test scripts/b.test.mjs # scripts/a.test.mjs",
    `echo '${command}'`,
    `echo ${command}`,
    `echo \\\n${command}`,
    `echo '\n${command}\n'`,
    `cat <<EOF\n${command}\nEOF`,
    `false && ${command}`,
    `${command} || true`,
    `if false; then\n${command}\nfi`,
    `exit 0\n${command}`,
    `cd console\n${command}`,
    "node --test --test-name-pattern=x scripts/a.test.mjs",
    "node --test engine-wasm/scripts/a.test.mjs",
    "node --test a.test.mjs",
    "# make guard",
    "echo make guard",
    "make -n guard",
    `set -n\n${command}`,
    `set -en\n${command}`,
    `set -o noexec\n${command}`,
    `set -e -o noexec\n${command}`,
    `set -eo noexec\n${command}`,
    `set -En\n${command}`,
    `set -nE\n${command}`,
    `set -euo pipefail -n\n${command}`,
    `set -euo pipefail -o noexec\n${command}`,
    `builtin set -n\n${command}`,
    `shopt -so noexec\n${command}`,
  ])
    assert.ok(!counted(run), run);
  for (const recipe of [`# ${command}`, `echo '${command}'`])
    assert.ok(!counted("make guard", { recipe }), `recipe: ${recipe}`);
  assert.ok(!counted(command, { "working-directory": "console" }));
  for (const set of [
    "set -e",
    "set -eux",
    "set -o pipefail",
    "set -uo pipefail",
    "set -euo pipefail",
    "set -e -o pipefail",
  ])
    assert.ok(counted(`${set}\n${command}`), set);
  assert.ok(counted(command, { shell: "bash" }));
  assert.ok(!counted(command, { shell: "bash -n {0}" }));
  assert.ok(!counted("make guard", { recipe: `set -n; ${command}` }));
});

test("auto-merge stays off and no sunset Mergify pull_request_rules return (#2483)", () => {
  assert.equal(
    config.mergify.merge_protections_settings?.auto_merge_conditions,
    undefined,
    "auto-merge must stay off for every other author",
  );
  // Mergify Workflow Automation is sunset: a `pull_request_rules` rule never
  // fires (#2457 sat silent). Automation belongs in GitHub Actions.
  assert.equal(
    config.mergify.pull_request_rules,
    undefined,
    ".mergify.yml must not contain pull_request_rules (sunset, never fires)",
  );
});

test("Dependabot auto-queue workflow triggers and conditions (#2483)", () => {
  const wf = yaml.parse(
    readFileSync(
      new URL(
        "../.github/workflows/dependabot-auto-queue.yml",
        import.meta.url,
      ),
      "utf8",
    ),
  );
  // Derived: every workflow that runs on pull_request must re-trigger the
  // queue evaluation, or one finishing after CI leaves the PR unqueued.
  const wfDir = new URL("../.github/workflows/", import.meta.url);
  const prWorkflows = readdirSync(wfDir)
    .filter((f) => /\.ya?ml$/.test(f))
    .map((f) => yaml.parse(readFileSync(new URL(f, wfDir), "utf8")))
    .filter((w) => w?.on && typeof w.on === "object" && "pull_request" in w.on)
    // A closed-only workflow (cancel-closed-pr-runs.yml, #3146) never reports
    // a check on an open PR, so it cannot leave a PR unqueued.
    .filter((w) => String(w.on.pull_request?.types) !== "closed")
    .map((w) => w.name)
    .sort();
  assert.ok(prWorkflows.includes(config.workflow.name));
  const { queue, "rerun-ci": rerun } = wf.jobs;
  const queue_group = (w) => String(w.jobs.queue.concurrency?.group);
  const push = yaml.parse(
    readFileSync(new URL("dependabot-push.yml", wfDir), "utf8"),
  );
  assert.deepEqual(
    [...wf.on.workflow_run.workflows].sort(),
    [...new Set([...prWorkflows, push.name])].sort(),
  );
  assert.deepEqual(wf.on.workflow_run.types, ["completed"]);
  // pull_request_target is restricted on public repos by default and ended
  // in startup_failure on every run (#2505): the signal is a pull_request run.
  assert.equal(wf.on.pull_request_target, undefined);
  assert.equal(push.on.pull_request_target, undefined);
  assert.deepEqual(push.on.pull_request, {
    types: ["synchronize"],
    branches: ["main"],
  });
  // Dependabot-actor runs get no secrets: the signal is secret-free and the
  // privileged job follows it.
  assert.deepEqual(push.permissions, {});
  assert.ok(!JSON.stringify(push).includes("secrets."));
  for (const job of Object.values(push.jobs)) {
    assert.match(job.if, /pull_request\.user\.login == 'dependabot\[bot\]'/);
    assert.match(job.if, /github\.actor == 'dependabot\[bot\]'/);
    // No checkout, no action at all: nothing that could run PR code.
    for (const step of job.steps) assert.equal(step.uses, undefined);
  }
  // One shared group serializes the hourly sweep and every per-PR run, so
  // they cannot race to post duplicate queue comments (#3089).
  assert.doesNotMatch(queue_group(wf), /\$\{\{/);
  assert.doesNotMatch(queue_group(wf), /head_sha/);
  assert.match(queue.if, /workflow_run\.event == 'pull_request'/);
  const run = queue.steps.map((s) => s.run ?? "").join("\n");
  assert.match(run, /node scripts\/dependabot-auto-queue\.mjs/);
  assert.match(
    run,
    /--json author,baseRefName,isDraft,mergeable,headRefOid,statusCheckRollup >/,
  );
  // Comment authors come from REST, which spells the App `<slug>[bot]` (#2686).
  assert.match(
    run,
    /gh api --paginate "repos\/\$REPO\/issues\/\$pr\/comments"/,
  );
  assert.match(rerun.if, /workflow_run\.name == 'Dependabot push'/);
  assert.match(rerun.if, /workflow_run\.event == 'pull_request'/);
  assert.doesNotMatch(rerun.if, /pull_request_target/);
  // For a pull_request run, workflow_run.head_sha is the pushed head.
  const rerunRun = rerun.steps.map((s) => s.run ?? "").join("\n");
  assert.match(JSON.stringify(rerun), /workflow_run\.head_sha/);
  assert.match(rerunRun, /\.head\.sha == env\.PUSHED_SHA/);
  assert.match(rerunRun, /dependabot\[bot\]/);
  assert.match(rerunRun, /\.base\.ref == "main"/);
  // Runs with secrets: never check out PR code there.
  for (const step of rerun.steps)
    assert.ok(!String(step.uses ?? "").startsWith("actions/checkout"));
  for (const step of queue.steps.filter((s) =>
    String(s.uses ?? "").startsWith("actions/checkout"),
  ))
    assert.equal(step.with?.ref, "main", "queue job must only check out main");
  // mergeable is lazily computed (UNKNOWN); nothing re-triggers after the last
  // check, so the queue step must poll past UNKNOWN rather than skip once.
  assert.match(
    queue.steps.map((s) => s.run ?? "").join("\n"),
    /!= "UNKNOWN"/,
    "queue job must poll while mergeable is UNKNOWN",
  );
  // Both jobs need an App token: GITHUB_TOKEN-caused events start no workflow.
  for (const job of [queue, rerun])
    assert.ok(
      job.steps.some((s) =>
        String(s.uses ?? "").startsWith("actions/create-github-app-token"),
      ),
    );
});

test("site (pages build) PR gate builds whatever pages.yml deploys (#2592)", () => {
  const load = (f) =>
    yaml.parse(
      readFileSync(
        new URL(`../.github/workflows/${f}`, import.meta.url),
        "utf8",
      ),
    );
  const pages = load("pages.yml");
  const ci = load("ci.yml");
  // One build definition, used by both workflows.
  const action = "./.github/actions/site-build";
  assert.ok(
    pages.jobs.build.steps.some((s) => s.uses === action),
    "pages.yml must build via site-build",
  );
  const site = Object.values(ci.jobs).find(
    (j) => j.name === "site (pages build)",
  );
  assert.ok(
    site?.steps.some((s) => s.uses === action),
    "ci.yml site job must build via site-build",
  );
  // The PR filter is exactly the deploy trigger paths (plus ci.yml itself).
  const step = ci.jobs.changes.steps.find((s) => s.id === "filter");
  const filter = yaml.parse(step.with.filters).site;
  const trigger = pages.on.push.paths;
  assert.deepEqual(
    [...filter].sort(),
    [...new Set([...trigger, ".github/workflows/ci.yml"])].sort(),
    "ci.yml `site` filter must equal pages.yml push.paths + ci.yml",
  );
  // The trigger must cover the build's non-website inputs too, so e.g. a
  // console/package-lock.json bump cannot skip the gate (#2592 class).
  for (const input of [
    "console/scripts/**",
    "console/package.json",
    "console/package-lock.json",
    "engine-wasm/**",
    "engine-core/**",
    ".github/actions/engine-wasm-pkg/**",
  ]) {
    assert.ok(
      trigger.includes(input),
      `pages.yml push.paths must cover ${input}`,
    );
  } // Transitive class: every local composite action the site build reaches
  // (site-build -> engine-wasm-pkg -> rest-codegen -> ...) is a build input,
  // so walk the `uses: ./.github/actions/*` graph and require each in the
  // trigger — a newly nested action cannot silently skip the gate.
  const seen = new Set();
  const walk = (dir) => {
    if (seen.has(dir)) return;
    seen.add(dir);
    const def = yaml.parse(
      readFileSync(new URL(`../${dir}/action.yml`, import.meta.url), "utf8"),
    );
    for (const s of def.runs?.steps ?? []) {
      const u = String(s.uses ?? "");
      if (u.startsWith("./.github/actions/")) walk(u.slice(2));
    }
  };
  walk(".github/actions/site-build");
  for (const dir of seen)
    assert.ok(
      trigger.includes(`${dir}/**`),
      `pages.yml push.paths must cover transitive action ${dir}/**`,
    );
  // Non-action inputs of `make console-wasm` / rest-codegen.
  for (const input of [
    "Makefile",
    "read-model/**",
    "spec/**",
    "scripts/**",
    "pyproject.toml",
    "uv.lock",
    "spec-patches/**",
    "openapi-generator-config.yaml",
    ".cargo/config.toml",
  ])
    assert.ok(
      trigger.includes(input),
      `pages.yml push.paths must cover ${input}`,
    );
  // Transitive class: every `file:` dep of console/package.json is
  // installed into the build, so its whole directory is an input.
  const consolePkg = JSON.parse(
    readFileSync(new URL("../console/package.json", import.meta.url), "utf8"),
  );
  for (const deps of [
    consolePkg.dependencies,
    consolePkg.devDependencies,
    consolePkg.optionalDependencies,
  ])
    for (const spec of Object.values(deps ?? {})) {
      const m = /^(?:file|link):\.\.\/([^/]+)/.exec(String(spec));
      if (m)
        assert.ok(
          trigger.includes(`${m[1]}/**`),
          `pages.yml push.paths must cover console file: dep ${m[1]}/**`,
        );
    }
  // engine-wasm/scripts/stamp-pkg.mjs derives the pkg version from it.
  assert.ok(
    trigger.includes("server/Cargo.toml"),
    "pages.yml push.paths must cover server/Cargo.toml",
  );
  // Transitive class: every crate engine-wasm path-depends on (and, through
  // them, their own path deps) is compiled into the wasm the site serves.
  const crates = new Set();
  const walkCrate = (dir) => {
    if (crates.has(dir)) return;
    const manifest = new URL(`../${dir}/Cargo.toml`, import.meta.url);
    // `generated*/` is gitignored codegen output; its inputs (spec/**,
    // spec-patches/**, openapi-generator-config.yaml, scripts/**) are
    // asserted above.
    if (/^generated(-[a-z]+)?$/.test(dir)) return;
    crates.add(dir);
    const toml = readFileSync(manifest, "utf8");
    for (const m of toml.matchAll(/\{[^}]*\bpath\s*=\s*"([^"]+)"/g)) {
      const parts = `${dir}/${m[1]}`.split("/");
      const out = [];
      for (const p of parts) {
        if (p === "..") out.pop();
        else if (p !== "." && p !== "") out.push(p);
      }
      walkCrate(out.join("/"));
    }
  };
  walkCrate("engine-wasm");
  for (const dir of crates)
    assert.ok(
      trigger.includes(`${dir}/**`),
      `pages.yml push.paths must cover engine-wasm path dep ${dir}/**`,
    );
});
