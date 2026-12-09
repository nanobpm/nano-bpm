// Tests for scripts/release-preflight.mjs (#2522).
// Run: node --test scripts/release-preflight.test.mjs
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync, mkdtempSync, mkdirSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import {
  optOutLines,
  workflowCredentials,
  requiredCredentials,
  missingCredentials,
  formatMissing,
  readReleaseWorkflows,
  stripComment,
  codeLines,
  blockBodyMask,
  preflight,
} from "./release-preflight.mjs";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");

const WF = `
on:
  push:
    tags: ['v*']
env:
  TOP: \${{ vars.TOP_VAR }}
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      # \${{ secrets.IN_COMMENT }} is ignored
      - run: echo \${{ secrets.GITHUB_TOKEN }} \${{ secrets.REPO_SECRET }}
  publish:
    environment: gateway-release
    if: vars.GATED != ''
    steps:
      - uses: x
        with:
          client-id: \${{ vars.CLIENT_ID }}
          private-key: \${{ secrets.KEY }}
          role: \${{ vars.OPTIONAL_ROLE }} # release-preflight: optional
  deploy:
    environment:
      name: 'prod'
      url: https://x
    steps:
      - run: echo \${{ secrets.PROD_KEY }}
`;

test("derives refs with their job's environment, skipping comments, builtins and optional refs", () => {
  const { refs, unresolvable } = workflowCredentials(WF);
  assert.deepEqual(unresolvable, []);
  const got = refs.map((r) => `${r.kind}.${r.name}@${r.environment ?? "-"}`).sort();
  assert.deepEqual(got, [
    "secrets.KEY@gateway-release",
    "secrets.PROD_KEY@prod",
    "secrets.REPO_SECRET@-",
    "vars.CLIENT_ID@gateway-release",
    "vars.GATED@-",
    "vars.TOP_VAR@-",
  ]);
});

test("dynamic lookups and dynamic environments are unresolvable", () => {
  for (const body of [
    "      - run: echo ${{ secrets[format('X_{0}', 1)] }}",
    "      - run: echo ${{ toJSON(secrets) }}",
    "      - run: echo ${{ vars['A'] }}",
    "    secrets: inherit",
    "    environment: ${{ inputs.env }}",
  ]) {
    const { unresolvable } = workflowCredentials(`jobs:\n  a:\n${body}\n`);
    assert.equal(unresolvable.length, 1, body);
  }
});

test("a quoted # does not hide a reference", () => {
  const { refs } = workflowCredentials('env:\n  R: "prefix # ${{ secrets.REQUIRED }}"\n  S: \'a # ${{ vars.V }}\' # ${{ secrets.C }}\n');
  assert.deepEqual(refs.map((r) => r.name).sort(), ["REQUIRED", "V"]);
});

test("environment: inside a run block scalar is not the job's environment", () => {
  const yml = "jobs:\n  a:\n    steps:\n      - run: |\n          environment: staging\n    environment: production\n    env:\n      K: ${{ secrets.K }}\n";
  const { refs, unresolvable } = workflowCredentials(yml);
  assert.deepEqual(unresolvable, []);
  assert.deepEqual(refs.map((r) => r.environment), ["production"]);
});

test("block-scalar environment and multi-line expressions are unresolvable", () => {
  for (const yml of [
    "jobs:\n  a:\n    environment: >-\n      ${{ inputs.environment }}\n",
    "jobs:\n  a:\n    env:\n      K: >-\n        ${{ secrets\n        ['MISSING_KEY'] }}\n",
  ]) {
    const { unresolvable } = workflowCredentials(yml);
    assert.ok(unresolvable.length >= 1, yml);
  }
});

test("missingCredentials: env, repo and org scopes satisfy; another env does not", () => {
  const required = requiredCredentials({ "w.yml": WF });
  const S = (...n) => new Set(n);
  const available = {
    repo: { vars: S("TOP_VAR", "GATED"), secrets: S("REPO_SECRET") },
    org: { vars: S(), secrets: S("PROD_KEY") },
    env: new Map([
      ["gateway-release", { vars: S(), secrets: S("KEY") }],
      ["other", { vars: S("CLIENT_ID"), secrets: S() }],
    ]),
  };
  const missing = missingCredentials(required, available);
  assert.deepEqual(missing.map((m) => m.name), ["CLIENT_ID"]);
  const msg = formatMissing(missing, "o/r");
  assert.match(msg, /variable CLIENT_ID -> set it on environment "gateway-release"/);
  assert.match(msg, /w\.yml/);
});

test("the v0.16.0 regression: unset plugin-release App credentials are caught", () => {
  const workflows = readReleaseWorkflows(root, ["publish-c8ctl-binaries.yml"]);
  const required = requiredCredentials(workflows);
  const empty = { vars: new Set(), secrets: new Set() };
  const missing = missingCredentials(required, { repo: empty, org: empty, env: new Map() });
  const names = missing.map((m) => `${m.kind}.${m.name}@${m.environment}`);
  assert.ok(names.includes("vars.PLUGIN_RELEASE_APP_CLIENT_ID@gateway-release"), names.join());
  assert.ok(names.includes("secrets.PLUGIN_RELEASE_APP_PRIVATE_KEY@gateway-release"), names.join());
});

test("quoted secrets: inherit fails closed", () => {
  for (const v of ['"inherit"', "'inherit'", "INHERIT"]) {
    const { unresolvable } = workflowCredentials(`jobs:\n  a:\n    uses: o/r/.github/workflows/x.yml@main\n    secrets: ${v}\n`);
    assert.equal(unresolvable.length, 1, v);
  }
});

test("contexts and names are case-insensitive", () => {
  const yml = "jobs:\n  a:\n    env:\n      A: ${{ SECRETS.key }}\n      B: ${{ secrets.github_token }}\n      C: ${{ Vars.v1 }}\n      D: ${{ SECRETS['X'] }}\n";
  const { refs, unresolvable } = workflowCredentials(yml);
  assert.deepEqual(refs.map((r) => `${r.kind}.${r.name}`), ["secrets.KEY", "vars.V1"]);
  assert.equal(unresolvable.length, 1);
  const S = (...n) => new Set(n);
  const req = requiredCredentials({ "x.yml": yml });
  const avail = { repo: { vars: S("v1"), secrets: S("KEY") }, org: { vars: S(), secrets: S() }, env: new Map() };
  assert.deepEqual(missingCredentials(req, avail), []);
});

// CI guard: every vars./secrets. mention in a release workflow must be visible
// to the derivation, so a new credential can never be silently missed.
test("every release workflow's credentials are statically derivable", () => {
  const workflows = readReleaseWorkflows(root);
  assert.ok(Object.keys(workflows).length > 0);
  for (const [file, yml] of Object.entries(workflows)) {
    const { refs, unresolvable } = workflowCredentials(yml);
    assert.deepEqual(unresolvable, [], `${file}: make the reference static so the pre-flight can see it`);
    // Raw count of non-comment mentions == derived + builtin + opted-out.
    let raw = 0;
    const raws = yml.split("\n");
    const codes = codeLines(yml);
    const optOut = optOutLines(yml);
    for (let i = 0; i < raws.length; i++) {
      if (optOut[i]) continue;
      const code = codes[i];
      raw += [...code.matchAll(/(?<![\w.-])(vars|secrets)\s*\.\s*(?!GITHUB_TOKEN\b)[A-Za-z_]/gi)].length;
    }
    assert.equal(refs.length, raw, `${file}: a vars./secrets. reference escaped the derivation`);
  }
});

test("release-tags runs the pre-flight before tagging", () => {
  const src = readFileSync(join(root, "scripts/release-tags.mjs"), "utf8");
  const pre = src.indexOf("preflight({");
  assert.ok(pre > 0, "release-tags.mjs must call preflight()");
  assert.ok(pre < src.indexOf('git("tag", p.tag, head)'), "pre-flight must run before any tag is created");
});

test("stripComment: an apostrophe in a plain scalar does not open a quote", () => {
  assert.equal(stripComment("run: echo don't # ${{ secrets.OLD }}"), "run: echo don't");
  assert.equal(stripComment('    - run: echo say "hi # x'), '    - run: echo say "hi');
  assert.equal(stripComment("run: 'a # b' # c"), "run: 'a # b'");
  assert.equal(stripComment("- 'x # y'"), "- 'x # y'");
  assert.equal(stripComment('key: "v # w"'), 'key: "v # w"');
});

test("a nested env/with `environment:` key does not become the job environment", () => {
  const yml = `jobs:
  pub:
    env:
      environment: staging
    steps:
      - uses: x/y@v1
        with:
          environment: staging
    environment: production
    runs-on: ubuntu-latest
    outputs:
      k: \${{ secrets.PROD_KEY }}
`;
  const { refs, unresolvable } = workflowCredentials(yml);
  assert.deepEqual(unresolvable, []);
  assert.equal(refs.length, 1);
  assert.equal(refs[0].environment, "production");
});

test("a # inside a block-scalar body does not hide a reference", () => {
  const yml = `jobs:
  pub:
    environment: production
    steps:
      - run: |
          echo "prefix # \${{ secrets.REQUIRED }}"
          # \${{ vars.IN_SHELL_COMMENT }}
`;
  const names = workflowCredentials(yml).refs.map((r) => `${r.kind}.${r.name}@${r.environment}`);
  assert.deepEqual(names, ["secrets.REQUIRED@production", "vars.IN_SHELL_COMMENT@production"]);
  assert.match(codeLines(yml)[5], /secrets\.REQUIRED/);
});

test("multi-line quoted scalar is unresolvable (fails closed)", () => {
  const yml = 'jobs:\n  a:\n    env:\n      T: "prefix\n        # ${{ secrets.REQUIRED }}"\n';
  const { unresolvable } = workflowCredentials(yml);
  assert.ok(unresolvable.some((u) => u.reason === "multi-line quoted scalar"));
  const single = "jobs:\n  a:\n    env:\n      T: 'it''s'\n";
  assert.deepEqual(workflowCredentials(single).unresolvable, []);
});

test("whitespace around the dereference dot is still a reference", () => {
  const yml = "jobs:\n  a:\n    env:\n      K: ${{ secrets . PLUGIN_KEY }}\n      V: ${{ vars .X }}\n";
  const names = workflowCredentials(yml).refs.map((r) => `${r.kind}.${r.name}`);
  assert.deepEqual(names, ["secrets.PLUGIN_KEY", "vars.X"]);
});

test("job-level if: needs repo/org names, not environment-only ones", () => {
  const yml =
    "jobs:\n  p:\n    if: vars.GATED != ''\n    environment: production\n    steps:\n      - run: echo ${{ vars.IN_ENV }}\n        if: vars.STEP_GATE\n";
  const { refs } = workflowCredentials(yml);
  const env = Object.fromEntries(refs.map((r) => [r.name, r.environment]));
  assert.deepEqual(env, { GATED: null, IN_ENV: "production", STEP_GATE: "production" });
  const required = requiredCredentials({ "w.yml": yml });
  const available = {
    repo: { vars: new Set(), secrets: new Set() },
    org: { vars: new Set(), secrets: new Set() },
    env: new Map([["production", { vars: new Set(["GATED", "IN_ENV", "STEP_GATE"]), secrets: new Set() }]]),
  };
  assert.deepEqual(missingCredentials(required, available).map((m) => m.name), ["GATED"]);
});

test("every pre-environment job key (runs-on, strategy, concurrency, ...) needs repo/org names", () => {
  const yml = [
    "jobs:",
    "  p:",
    "    environment: production",
    "    runs-on: ${{ vars.RUNNER }}",
    "    strategy:",
    "      matrix:",
    "        x: ${{ fromJSON(vars.M) }}",
    "    concurrency: ${{ vars.GROUP }}",
    "    timeout-minutes: ${{ fromJSON(vars.TMO) }}",
    "    container:",
    "      image: ${{ vars.IMG }}",
    "    env:",
    "      A: ${{ vars.ENV_OK }}",
    "    outputs:",
    "      o: ${{ secrets.OUT_OK }}",
    "    steps:",
    "      - run: echo ${{ vars.STEP_OK }}",
    "",
  ].join("\n");
  const env = Object.fromEntries(workflowCredentials(yml).refs.map((r) => [r.name, r.environment]));
  assert.deepEqual(env, {
    RUNNER: null, M: null, GROUP: null, TMO: null, IMG: null,
    ENV_OK: "production", OUT_OK: "production", STEP_OK: "production",
  });
});

test("quoted YAML keys are the same keys (environment, job, name)", () => {
  for (const k of ['"environment"', "'environment'"]) {
    const yml = `jobs:\n  "a":\n    ${k}: \${{ inputs.environment }}\n    steps:\n      - run: x\n`;
    assert.equal(workflowCredentials(yml).unresolvable.length, 1, k);
  }
  const yml = `jobs:\n  "a":\n    "environment":\n      "name": prod\n    "runs-on": \${{ vars.R }}\n    steps:\n      - run: \${{ secrets.K }}\n`;
  const { refs } = workflowCredentials(yml);
  assert.deepEqual(refs.map((r) => `${r.name}@${r.environment}`), ["R@null", "K@prod"]);
});

test("wildcard object filters on vars/secrets are unresolvable", () => {
  for (const e of ["toJSON(secrets.*)", "toJSON(vars.*)", "secrets . *"]) {
    const yml = `jobs:\n  a:\n    steps:\n      - run: echo \${{ ${e} }}\n`;
    assert.equal(workflowCredentials(yml).unresolvable.length, 1, e);
  }
});

test("opt-out marker only counts in a real trailing comment", () => {
  const cases = [
    'jobs:\n  a:\n    env:\n      T: "${{ secrets.REQ }} # release-preflight: optional"\n',
    "jobs:\n  a:\n    env:\n      T: '${{ secrets.REQ }} # release-preflight: optional'\n",
    "jobs:\n  a:\n    steps:\n      - run: |\n          echo ${{ secrets.REQ }} # release-preflight: optional\n",
  ];
  for (const yml of cases) {
    assert.deepEqual(workflowCredentials(yml).refs.map((r) => r.name), ["REQ"], yml);
    assert.ok(!optOutLines(yml).some(Boolean), yml);
  }
  const ok = "jobs:\n  a:\n    env:\n      T: ${{ secrets.OPT }} # release-preflight: optional\n";
  assert.deepEqual(workflowCredentials(ok).refs, []);
});

test("quoted YAML keys are the same keys (block scalar, jobs, secrets: inherit)", () => {
  for (const q of ['"', "'"]) {
    const block = workflowCredentials(`jobs:\n  a:\n    steps:\n      - name: x\n        ${q}run${q}: |\n          echo "prefix # \${{ secrets.REQUIRED }}"\n`);
    assert.ok(block.refs.some((r) => r.name === "REQUIRED"), `block ${q}`);
    const jobs = workflowCredentials(`${q}jobs${q}:\n  a:\n    environment: \${{ inputs.env }}\n`);
    assert.ok(jobs.unresolvable.some((u) => /dynamic environment/.test(u.reason)), `jobs ${q}`);
    const inh = workflowCredentials(`jobs:\n  a:\n    uses: o/r/.github/workflows/x.yml@main\n    ${q}secrets${q}: inherit\n`);
    assert.ok(inh.unresolvable.some((u) => /inherit/.test(u.reason)), `inherit ${q}`);
  }
});

test("whole-context use with any function spelling fails closed", () => {
  for (const e of ["toJSON (secrets)", "toJSON (vars)", "toJSON( secrets )", "format('{0}', secrets)", "secrets"]) {
    const { unresolvable } = workflowCredentials(`jobs:\n  a:\n    steps:\n      - run: echo \${{ ${e} }}\n`);
    assert.ok(unresolvable.some((u) => /dynamic vars\/secrets/.test(u.reason)), e);
  }
  const ok = workflowCredentials("jobs:\n  a:\n    env:\n      K: ${{ secrets.K }}\n      V: ${{ vars . X }}\n");
  assert.equal(ok.unresolvable.length, 0);
  // `vars`/`secrets` inside a string literal is data, not a context reference.
  for (const e of ["contains(github.head_ref, 'secrets')", "format('it''s vars {0}', github.ref)"]) {
    const lit = workflowCredentials(`jobs:\n  a:\n    steps:\n      - run: echo \${{ ${e} }}\n`);
    assert.equal(lit.unresolvable.length, 0, e);
  }
});

test("whole-context use in implicit if: conditions fails closed (job and step)", () => {
  for (const c of ["contains(toJSON(vars), 'RELEASE_ENABLED')", "\"toJSON(secrets) != '{}'\"", "'toJSON(vars) != ''{}'''"]) {
    const job = workflowCredentials(`jobs:\n  a:\n    if: ${c}\n    runs-on: x\n`);
    assert.ok(job.unresolvable.some((u) => /dynamic vars\/secrets/.test(u.reason)), `job ${c}`);
    const step = workflowCredentials(`jobs:\n  a:\n    steps:\n      - if: ${c}\n        run: echo\n`);
    assert.ok(step.unresolvable.some((u) => /dynamic vars\/secrets/.test(u.reason)), `step ${c}`);
  }
  // A block-scalar condition's body is an implicit expression: whole-context use fails closed.
  for (const h of [">-", "|"]) {
    const job = workflowCredentials(`jobs:\n  a:\n    if: ${h}\n      toJSON(vars) != '{}'\n    runs-on: x\n`);
    assert.ok(job.unresolvable.length > 0, `job ${h}`);
    const step = workflowCredentials(`jobs:\n  a:\n    steps:\n      - if: ${h}\n          toJSON(secrets) != '{}'\n        run: echo\n`);
    assert.ok(step.unresolvable.length > 0, `step ${h}`);
  }
  const ok = workflowCredentials("jobs:\n  a:\n    if: vars.X == 'secrets'\n    steps:\n      - if: github.ref == 'vars'\n        run: echo\n");
  assert.equal(ok.unresolvable.length, 0);
});

test("block-scalar job-level if: is pre-environment like a single-line one", () => {
  for (const h of ["|", ">-"]) {
    for (const body of ["vars.GATE == 'on'", "${{ vars.GATE == 'on' }}"]) {
      const r = workflowCredentials(`jobs:\n  a:\n    environment: prod\n    if: ${h}\n      ${body}\n    steps:\n      - run: echo \${{ secrets.S }}\n`);
      assert.equal(r.unresolvable.length, 0, `${h} ${body}`);
      const gate = r.refs.find((x) => x.name === "GATE");
      assert.ok(gate, `${h} ${body}`);
      assert.equal(gate.environment, null, `${h} ${body}: only repo/org names satisfy a job-level if`);
      assert.equal(r.refs.find((x) => x.name === "S").environment, "prod");
    }
  }
});

test("a sibling folded if: after `- run: |` is a condition, not run-body text", () => {
  const r = workflowCredentials("jobs:\n  a:\n    steps:\n      - run: |\n          echo hi\n        if: >-\n          contains(toJSON(vars), 'RELEASE_ENABLED')\n");
  assert.ok(r.unresolvable.length > 0);
  const m = blockBodyMask("      - run: |\n          echo hi\n        if: x\n".split("\n"));
  assert.deepEqual(m.slice(0, 3), [false, true, false]);
});

test("anchored job and jobs headers are rejected explicitly", () => {
  for (const yml of [
    "jobs:\n  publish: &release_job\n    environment: ${{ inputs.env }}\n    steps:\n      - run: echo ${{ secrets.S }}\n",
    "jobs: &release_jobs\n  publish:\n    environment: ${{ inputs.env }}\n    steps:\n      - run: echo ${{ secrets.S }}\n",
    "jobs:\n  other: *release_job\n",
  ]) {
    assert.ok(workflowCredentials(yml).unresolvable.length > 0, yml);
  }
});

test("a double-quoted scalar with a backslash escape next to ${{ }} fails closed (both gates)", () => {
  const bad = [
    'run: "echo \\" ${{ secrets.A }}"',
    'run: "a\\\\b ${{ vars.B }}"',
    'env:\n          X: "\\x41${{ secrets.C }}"',
    // The escape spells the `$` itself: no literal `${{` on the line.
    'run: "\\u0024{{ secrets.RELEASE_TOKEN }}"',
    'run: "\\x24{{ secrets.RELEASE_TOKEN }}"',
    'run: "\\U00000024{{ vars.D }}"',
    'run: "$\\x7b{ secrets.E }}"',
    'run: "$\\u007B\\u007b secrets.F }}"',
  ];
  for (const b of bad) {
    const yml = `jobs:\n  a:\n    steps:\n      - ${b}\n`;
    const { unresolvable } = workflowCredentials(yml);
    assert.ok(unresolvable.some((u) => /escaped double-quoted/.test(u.reason)), b);
    // The pre-flight gate refuses the workflow too.
    const dir = mkdtempSync(join(tmpdir(), "rpf-"));
    try {
      mkdirSync(join(dir, ".github/workflows"), { recursive: true });
      writeFileSync(join(dir, ".github/workflows/release-x.yml"), yml);
      assert.throws(() => preflight({ root: dir, repo: "o/r", log: () => {} }), /cannot derive/, b);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }
  // No escape, or an escape without an expression, stays resolvable.
  for (const ok of ['run: "echo ${{ secrets.A }}"', 'run: "a\\\\b"', "run: 'a\\b ${{ secrets.A }}'"]) {
    assert.equal(workflowCredentials(`jobs:\n  a:\n    steps:\n      - ${ok}\n`).unresolvable.length, 0, ok);
  }
});

// A plain (unquoted, non-block) `if:` scalar folds indented continuation lines
// into one expression; the per-line scan cannot read it, so it fails closed.
test("multi-line plain if: condition is unresolvable (fails closed)", () => {
  const job = workflowCredentials("jobs:\n  a:\n    if: contains(\n      toJSON(vars), 'RELEASE_ENABLED')\n    runs-on: x\n");
  assert.ok(job.unresolvable.some((u) => u.reason === "multi-line plain if: scalar"), JSON.stringify(job));
  const step = workflowCredentials("jobs:\n  a:\n    steps:\n      - if: contains(\n\n          toJSON(secrets), 'X')\n        run: echo\n");
  assert.ok(step.unresolvable.some((u) => u.reason === "multi-line plain if: scalar"), JSON.stringify(step));
  // A single-line plain condition followed by a sibling key is fine.
  const ok = workflowCredentials("jobs:\n  a:\n    if: github.ref == 'x'\n    runs-on: x\n");
  assert.deepEqual(ok.unresolvable, []);
});

test("anchored/tagged block scalar body is scanned, not comment-stripped", () => {
  const yml = "jobs:\n  a:\n    steps:\n      - run: &rs |\n          echo \"p # ${{ secrets.REQUIRED }}\"\n      - run: !!str >-\n          echo \"p # ${{ vars.V2 }}\"\n";
  const r = workflowCredentials(yml);
  const names = r.refs.map((x) => x.name);
  assert.ok(names.includes("REQUIRED") && names.includes("V2"), JSON.stringify(r));
  const code = codeLines(yml).join("\n");
  assert.ok(code.includes("secrets.REQUIRED") && code.includes("vars.V2"), code);
});

test("empty-valued if: continued on the next line is unresolvable", () => {
  const job = workflowCredentials("jobs:\n  a:\n    if:\n      contains(toJSON(vars), 'X')\n    runs-on: x\n");
  assert.ok(job.unresolvable.some((u) => u.reason === "multi-line plain if: scalar"), JSON.stringify(job));
  const step = workflowCredentials("jobs:\n  a:\n    steps:\n      - if:\n          contains(toJSON(secrets), 'X')\n        run: echo\n");
  assert.ok(step.unresolvable.some((u) => u.reason === "multi-line plain if: scalar"), JSON.stringify(step));
});

test("anchored/tagged quoted scalars keep the reference after an in-quote #", () => {
  for (const v of ['&token "prefix # ${{ secrets.REQUIRED }}"', '!!str "p # ${{ secrets.REQUIRED }}"',
    '&a !!str \'p # ${{ secrets.REQUIRED }}\'']) {
    const yml = `jobs:\n  a:\n    runs-on: x\n    env:\n      TOKEN: ${v}\n`;
    const { refs } = workflowCredentials(yml);
    assert.ok(refs.some((r) => r.name === "REQUIRED"), v);
  }
});

test("any double-quoted escape in an if: value fails closed", () => {
  for (const v of ['"toJSON(\\u0076ars) != \'{}\'"', '"\\x73ecrets.X != \'\'"']) {
    for (const yml of [`jobs:\n  a:\n    if: ${v}\n    runs-on: x\n`,
      `jobs:\n  a:\n    runs-on: x\n    steps:\n      - if: ${v}\n        run: echo\n`]) {
      assert.ok(workflowCredentials(yml).unresolvable.length > 0, yml);
    }
  }
});

test("YAML anchors, aliases and tags fail closed", () => {
  const cases = {
    anchor: "jobs:\n  a:\n    if: &gate 'contains(toJSON(vars), ''X'')'\n",
    anchorEnv: "jobs:\n  a:\n    environment: &target >-\n      ${{ inputs.target }}\n",
    alias: "jobs:\n  s:\n    environment: staging\n    env: &c\n      K: ${{ secrets.RELEASE_KEY }}\n  p:\n    environment: production\n    env: *c\n",
    tag: "jobs:\n  a:\n    env:\n      K: !!str ${{ secrets.X }}\n",
    flowAlias: "jobs:\n  a:\n    needs: [b, *c]\n",
    flowMapAnchor: "jobs:\n  a:\n    env: {K: &k x}\n",
  };
  for (const [name, yml] of Object.entries(cases)) {
    const { unresolvable } = workflowCredentials(yml);
    assert.ok(unresolvable.some((u) => /anchor\/alias\/tag/.test(u.reason)), name);
  }
  // Not node properties: indicators inside quotes, plain-scalar content, block bodies.
  for (const yml of [
    "jobs:\n  a:\n    if: '!cancelled()'\n",
    "jobs:\n  a:\n    steps:\n      - run: a && b *c !d\n",
    "jobs:\n  a:\n    steps:\n      - run: echo a, *.txt\n",
    "jobs:\n  a:\n    steps:\n      - run: grep -v x [!a]\n",
    "jobs:\n  a:\n    steps:\n      - run: echo {&b}\n",
    "jobs:\n  a:\n    steps:\n      - run: |\n          !x && *y\n          &z\n",
  ]) {
    const { unresolvable } = workflowCredentials(yml);
    assert.deepEqual(unresolvable, [], yml);
  }
});

test("flow-style if: (implicit condition in a flow collection) fails closed", () => {
  for (const yml of [
    "jobs:\n  a:\n    steps:\n      - {if: \"contains(toJSON(vars), 'RELEASE_ENABLED')\", run: echo publish}\n",
    "jobs:\n  a:\n    steps: [{if: \"contains(toJSON(vars), 'X')\", run: echo publish}]\n",
    "jobs:\n  a:\n    steps:\n      - {run: echo, 'if': vars.X}\n",
    "jobs:\n  a:\n    steps:\n      - {\"if\": success()}\n",
  ]) {
    const { unresolvable } = workflowCredentials(yml);
    assert.ok(unresolvable.some((u) => /flow-style if:/.test(u.reason)), yml);
  }
  // Plain scalars mentioning `{if:` are not flow collections.
  for (const yml of [
    "jobs:\n  a:\n    steps:\n      - run: echo '{if: x}'\n",
    "jobs:\n  a:\n    steps:\n      - run: |\n          {if: x}\n",
  ]) {
    assert.deepEqual(workflowCredentials(yml).unresolvable, [], yml);
  }
});

test("pre-flight follows local reusable workflows (security-gate RELEASE_APP_ID)", () => {
  const workflows = readReleaseWorkflows(root, ["release-ai-assert-npm.yml"]);
  assert.ok("security-gate.yml" in workflows, "the called security-gate.yml must be read");
  const names = requiredCredentials(workflows).map((r) => r.name);
  assert.ok(names.includes("RELEASE_APP_ID"), `RELEASE_APP_ID missing from ${names}`);
});
