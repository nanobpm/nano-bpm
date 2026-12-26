// Tests for scripts/release-preflight.mjs (#2522).
// Run: node --test scripts/release-preflight.test.mjs
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync, mkdtempSync, mkdirSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { Lexer } from "yaml";

import {
  workflowCredentials,
  requiredCredentials,
  missingCredentials,
  formatMissing,
  readReleaseWorkflows,
  localReusableWorkflows,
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
    const yml = body.startsWith("      -") ? `jobs:\n  a:\n    steps:\n${body}\n` : `jobs:\n  a:\n${body}\n`;
    const { unresolvable } = workflowCredentials(yml);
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
// to the derivation, so a new credential can never be silently missed. The raw
// count is independent of the parser's tree: every lexed token is matched after
// decoding its quoting (a double-quoted `\u0073ecrets.X` is a mention), and each
// mention is either a derived requirement, an accounted-for skip (builtin /
// opted out / outside an expression), or inside a comment.
const MENTION = /(?<![\w.-])(vars|secrets)\s*\.\s*[A-Za-z_]/gi;

/** Decode a lexed scalar token's quoting the way YAML does (escapes, '' and line folding are irrelevant to the count). */
function decodeToken(tok) {
  if (tok.startsWith('"')) {
    // An escaped line break joins the lines and drops the continuation's
    // indentation; an unescaped one folds (indentation is not content).
    return tok.replace(/\\\r?\n[ \t]*/g, "").replace(/[ \t]*\r?\n[ \t]*/g, " ").replace(/\\(x[0-9a-fA-F]{2}|u[0-9a-fA-F]{4}|U[0-9a-fA-F]{8}|[\s\S])/g, (_, e) => {
      if (/^[xuU]/.test(e)) return String.fromCodePoint(parseInt(e.slice(1), 16));
      return { n: "\n", t: "\t", r: "\r", 0: "\0", " ": " ", "/": "/", '"': '"', "\\": "\\" }[e] ?? "";
    });
  }
  if (tok.startsWith("'")) return tok.replace(/[ \t]*\r?\n[ \t]*/g, " ").replace(/''/g, "'");
  return tok;
}

function assertAccounted(file, yml) {
  const { refs, skipped, unresolvable } = workflowCredentials(yml);
  assert.deepEqual(unresolvable, [], `${file}: make the reference static so the pre-flight can see it`);
  let raw = 0;
  let inComments = 0;
  for (const tok of new Lexer().lex(yml)) {
    const n = [...decodeToken(tok).matchAll(MENTION)].length;
    raw += n;
    if (tok.startsWith("#")) inComments += n;
  }
  assert.equal(refs.length + skipped.length + inComments, raw, `${file}: a vars./secrets. reference escaped the derivation`);
}

test("every release workflow's credentials are statically derivable", () => {
  const workflows = readReleaseWorkflows(root);
  assert.ok(Object.keys(workflows).length > 0);
  for (const [file, yml] of Object.entries(workflows)) assertAccounted(file, yml);
});

test("the accounting guard counts decoded scalars (escaped references)", () => {
  for (const yml of [
    'jobs:\n  a:\n    steps:\n      - run: "${{ \\u0073ecrets.G }}"\n',
    'jobs:\n  a:\n    steps:\n      - run: "${{ \\x73ecrets.G }}"\n',
    'jobs:\n  a:\n    steps:\n      - run: "${{ format(\'}}{0}\', secrets.G) }}"\n',
    "jobs:\n  a:\n    steps:\n      - run: 'x ${{ secrets.G }}' # vars.Y\n",
    // escaped line break: YAML drops the continuation line's indentation
    'jobs:\n  a:\n    steps:\n      - run: "${{ sec\\\n          rets.G }}"\n',
  ]) {
    assertAccounted(yml, yml);
    assert.deepEqual(workflowCredentials(yml).refs.map((r) => r.name), ["G"], yml);
  }
});

test("pre-flight follows local reusable workflows (security-gate RELEASE_APP_ID)", () => {
  const workflows = readReleaseWorkflows(root, ["release-ai-assert-npm.yml"]);
  assert.ok("security-gate.yml" in workflows, "the called security-gate.yml must be read");
  const names = requiredCredentials(workflows).map((r) => r.name);
  assert.ok(names.includes("RELEASE_APP_ID"), `RELEASE_APP_ID missing from ${names}`);
});

test("reusable-workflow calls are discovered in quoted and flow-style jobs", () => {
  for (const yml of [
    "jobs:\n  g:\n    uses: ./.github/workflows/security-gate.yml\n",
    "jobs:\n  g:\n    uses: './.github/workflows/security-gate.yml'\n",
    'jobs:\n  g:\n    uses: "./.github/workflows/security-gate.yml"\n',
    "jobs:\n  g: { uses: ./.github/workflows/security-gate.yml }\n",
    "jobs: { g: { uses: './.github/workflows/security-gate.yml' } }\n",
  ]) {
    assert.deepEqual(localReusableWorkflows(yml), ["security-gate.yml"], yml);
  }
  assert.deepEqual(localReusableWorkflows("jobs:\n  g:\n    uses: org/repo/.github/workflows/x.yml@v1\n"), []);
});

test("YAML anchors, aliases and tags fail closed (derivation and pre-flight)", () => {
  const cases = {
    anchoredJob: "jobs:\n  a: &j\n    steps:\n      - run: ${{ secrets.X }}\n",
    anchoredMapping: "jobs:\n  a:\n    env: &c\n      K: ${{ secrets.X }}\n",
    flowAlias: "jobs:\n  s:\n    env: &c { K: '${{ secrets.X }}' }\n  p:\n    environment: production\n    env: { E: *c }\n",
    taggedScalar: "jobs:\n  a:\n    env:\n      K: !!str ${{ secrets.X }}\n",
  };
  for (const [name, yml] of Object.entries(cases)) {
    const { unresolvable } = workflowCredentials(yml);
    assert.ok(unresolvable.some((u) => /anchor\/alias\/tag/.test(u.reason)), name);
    const dir = mkdtempSync(join(tmpdir(), "preflight-yaml-"));
    try {
      mkdirSync(join(dir, ".github/workflows"), { recursive: true });
      writeFileSync(join(dir, ".github/workflows/release-x.yml"), yml);
      assert.throws(() => preflight({ root: dir, files: ["release-x.yml"], repo: "o/r", log: () => {} }), /cannot derive/, name);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }
});

test("}} inside an expression string literal does not close it", () => {
  for (const yml of [
    "jobs:\n  a:\n    env:\n      T: ${{ format('}}{0}', secrets.REQUIRED) }}\n",
    "jobs:\n  a:\n    env:\n      T: ${{ format('it''s }}{0}', secrets.REQUIRED) }}\n",
  ]) {
    const { refs, skipped, unresolvable } = workflowCredentials(yml);
    assert.deepEqual(unresolvable, [], yml);
    assert.deepEqual(refs.map((r) => r.name), ["REQUIRED"], yml);
    assert.deepEqual(skipped, [], yml);
  }
  const { unresolvable } = workflowCredentials("jobs:\n  a:\n    env:\n      T: ${{ format('}}, secrets.X }}\n");
  assert.ok(unresolvable.some((u) => /unterminated/.test(u.reason)));
});

test("comments are parsed, not guessed: apostrophes and quoted # are content", () => {
  const yml = [
    "jobs:",
    "  a:",
    "    steps:",
    "      - run: echo don't ${{ secrets.ONE }} # ${{ secrets.OLD }}",
    "      - run: 'a # ${{ secrets.TWO }}' # ${{ secrets.C }}",
    '      - run: "v # ${{ vars.THREE }}"',
    "",
  ].join("\n");
  const { refs, unresolvable } = workflowCredentials(yml);
  assert.deepEqual(unresolvable, []);
  assert.deepEqual(refs.map((r) => r.name), ["ONE", "TWO", "THREE"]);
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
  const r = workflowCredentials(yml);
  assert.deepEqual(r.refs.map((x) => `${x.kind}.${x.name}@${x.environment}:${x.line}`),
    ["secrets.REQUIRED@production:6", "vars.IN_SHELL_COMMENT@production:7"]);
});

test("multi-line quoted and folded scalars are decoded, not failed closed (#2559)", () => {
  for (const yml of [
    'jobs:\n  a:\n    env:\n      T: "prefix\n        # ${{ secrets.REQUIRED }}"\n',
    "jobs:\n  a:\n    env:\n      T: >-\n        ${{ secrets\n        .REQUIRED }}\n",
    "jobs:\n  a:\n    env:\n      T: 'it''s ${{ secrets.REQUIRED }}'\n",
  ]) {
    const { refs, unresolvable } = workflowCredentials(yml);
    assert.deepEqual(unresolvable, [], yml);
    assert.deepEqual(refs.map((r) => r.name), ["REQUIRED"], yml);
  }
});

test("unterminated ${{ fails closed", () => {
  const { unresolvable } = workflowCredentials("jobs:\n  a:\n    env:\n      T: ${{ secrets.X\n");
  assert.ok(unresolvable.some((u) => /unterminated/.test(u.reason)));
});

test("opt-out marker only counts in a real trailing comment", () => {
  const cases = [
    'jobs:\n  a:\n    env:\n      T: "${{ secrets.REQ }} # release-preflight: optional"\n',
    "jobs:\n  a:\n    env:\n      T: '${{ secrets.REQ }} # release-preflight: optional'\n",
    "jobs:\n  a:\n    steps:\n      - run: |\n          echo ${{ secrets.REQ }} # release-preflight: optional\n",
  ];
  for (const yml of cases) {
    assert.deepEqual(workflowCredentials(yml).refs.map((r) => r.name), ["REQ"], yml);
  }
  const ok = "jobs:\n  a:\n    env:\n      T: ${{ secrets.OPT }} # release-preflight: optional\n";
  const r = workflowCredentials(ok);
  assert.deepEqual(r.refs, []);
  assert.deepEqual(r.skipped.map((s) => `${s.name}:${s.reason}`), ["OPT:optional"]);
});

test("a sibling folded if: after `- run: |` is a condition, not run-body text", () => {
  const r = workflowCredentials("jobs:\n  a:\n    steps:\n      - run: |\n          echo hi\n        if: >-\n          contains(toJSON(vars), 'RELEASE_ENABLED')\n");
  assert.ok(r.unresolvable.some((u) => /dynamic vars\/secrets/.test(u.reason)));
});

test("double-quoted escapes are decoded before the expression is read (#2559)", () => {
  const cases = {
    'run: "echo \\" ${{ secrets.A }}"': ["secrets.A"],
    'run: "a\\\\b ${{ vars.B }}"': ["vars.B"],
    // The escape spells the expression's own delimiters: GitHub sees `${{ }}`.
    'run: "\\u0024{{ secrets.RELEASE_TOKEN }}"': ["secrets.RELEASE_TOKEN"],
    'run: "\\x24{{ secrets.E }}"': ["secrets.E"],
    'run: "$\\u007B\\u007b secrets.F }}"': ["secrets.F"],
    'run: "${{ \\u0073ecrets.G }}"': ["secrets.G"],
    'run: "a\\\\b"': [],
  };
  for (const [step, want] of Object.entries(cases)) {
    const { refs, unresolvable } = workflowCredentials(`jobs:\n  a:\n    steps:\n      - ${step}\n`);
    assert.deepEqual(unresolvable, [], step);
    assert.deepEqual(refs.map((r) => `${r.kind}.${r.name}`), want, step);
  }
  // An escape that spells a whole-context use in an implicit if: still fails closed.
  for (const v of ['"toJSON(\\u0076ars) != \'{}\'"', '"\\x73ecrets[\'X\'] != \'\'"']) {
    const yml = `jobs:\n  a:\n    runs-on: x\n    steps:\n      - if: ${v}\n        run: echo\n`;
    assert.ok(workflowCredentials(yml).unresolvable.some((u) => /dynamic/.test(u.reason)), v);
  }
  const esc = workflowCredentials('jobs:\n  a:\n    if: "\\x73ecrets.X != \'\'"\n    runs-on: x\n');
  assert.deepEqual(esc.refs.map((r) => r.name), ["X"]);
});

test("multi-line plain if: conditions are read as one implicit expression (#2559)", () => {
  for (const yml of [
    "jobs:\n  a:\n    if: contains(\n      toJSON(vars), 'RELEASE_ENABLED')\n    runs-on: x\n",
    "jobs:\n  a:\n    steps:\n      - if: contains(\n\n          toJSON(secrets), 'X')\n        run: echo\n",
    "jobs:\n  a:\n    if:\n      contains(toJSON(vars), 'X')\n    runs-on: x\n",
  ]) {
    assert.ok(workflowCredentials(yml).unresolvable.some((u) => /dynamic vars\/secrets/.test(u.reason)), yml);
  }
  const ok = workflowCredentials("jobs:\n  a:\n    environment: prod\n    if: vars.A ==\n      vars.B\n    runs-on: x\n");
  assert.deepEqual(ok.unresolvable, []);
  assert.deepEqual(ok.refs.map((r) => `${r.name}@${r.environment}`), ["A@null", "B@null"]);
});

test("flow-style collections are parsed: their if: is an implicit condition (#2559)", () => {
  for (const yml of [
    "jobs:\n  a:\n    steps:\n      - {if: \"contains(toJSON(vars), 'RELEASE_ENABLED')\", run: echo publish}\n",
    "jobs:\n  a:\n    steps: [{if: \"contains(toJSON(vars), 'X')\", run: echo publish}]\n",
  ]) {
    assert.ok(workflowCredentials(yml).unresolvable.some((u) => /dynamic vars\/secrets/.test(u.reason)), yml);
  }
  const r = workflowCredentials("jobs:\n  a:\n    environment: prod\n    steps:\n      - {run: echo, 'if': vars.X}\n");
  assert.deepEqual(r.unresolvable, []);
  assert.deepEqual(r.refs.map((x) => `${x.name}@${x.environment}`), ["X@prod"]);
});

test("malformed YAML and non-mapping jobs fail closed", () => {
  for (const yml of [
    "jobs:\n  a:\n    env:\n      K: ${{ secrets.K }}\n     bad: [\n",
    "jobs:\n  a: 1\n  a: 2\n",
    "jobs: [a]\n",
    "jobs:\n  a: [b]\n",
  ]) {
    assert.ok(workflowCredentials(yml).unresolvable.length > 0, yml);
  }
});
