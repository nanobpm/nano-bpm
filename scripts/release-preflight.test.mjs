// Tests for scripts/release-preflight.mjs (#2522).
// Run: node --test scripts/release-preflight.test.mjs
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import {
  workflowCredentials,
  requiredCredentials,
  missingCredentials,
  formatMissing,
  readReleaseWorkflows,
  stripComment,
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
    "vars.GATED@gateway-release",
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
    repo: { vars: S("TOP_VAR"), secrets: S("REPO_SECRET") },
    org: { vars: S(), secrets: S("PROD_KEY") },
    env: new Map([
      ["gateway-release", { vars: S("GATED"), secrets: S("KEY") }],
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
    for (const line of yml.split("\n")) {
      if (/^\s*#/.test(line) || /#\s*release-preflight:\s*optional\b/.test(line)) continue;
      const code = stripComment(line);
      raw += [...code.matchAll(/\b(vars|secrets)\.(?!GITHUB_TOKEN\b)[A-Za-z_]/g)].length;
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
