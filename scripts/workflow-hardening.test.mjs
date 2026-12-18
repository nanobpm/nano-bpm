// Workflow supply-chain hardening guard (#2286).
//
// Every third-party action (workflows and composite actions) must be pinned to
// a full 40-hex commit SHA, with the human-readable version in a trailing
// comment, so a moved upstream tag or branch cannot change what runs in a job
// that holds credentials. Every workflow must also declare a top-level
// `permissions:` block, so no job silently inherits the repository default
// token scope. Local composites (`uses: ./...`) and `docker://` refs pinned by
// digest are exempt from the SHA rule.
import assert from 'node:assert/strict';
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { parse as parseYaml } from 'yaml';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const workflowsDir = join(root, '.github', 'workflows');
const actionsDir = join(root, '.github', 'actions');

/** Violations of the SHA-pin rule in one YAML text. */
export function unpinnedUses(name, text) {
  const bad = [];
  const lines = text.split('\n');
  for (let i = 0; i < lines.length; i++) {
    const m = lines[i].match(/^\s*(?:-\s+)?uses:\s*['"]?([^\s'"#]+)['"]?\s*(#.*)?$/);
    if (!m) continue;
    const [, ref, comment] = m;
    if (ref.startsWith('./')) continue;
    if (ref.startsWith('docker://')) {
      if (!/@sha256:[0-9a-f]{64}$/.test(ref)) bad.push(`${name}:${i + 1}: ${ref} (docker image not pinned by digest)`);
      continue;
    }
    if (!/@[0-9a-f]{40}$/.test(ref)) {
      bad.push(`${name}:${i + 1}: ${ref} (not pinned to a 40-hex commit SHA)`);
    } else if (!comment || !/#\s*\S/.test(comment)) {
      bad.push(`${name}:${i + 1}: ${ref} (missing trailing "# <version>" comment)`);
    }
  }
  return bad;
}

/** True when a workflow text declares a top-level `permissions:` key. */
export function hasTopLevelPermissions(text) {
  return /^permissions:/m.test(text);
}

function yamlFiles() {
  const files = readdirSync(workflowsDir)
    .filter((f) => /\.ya?ml$/.test(f))
    .map((f) => ({ name: `.github/workflows/${f}`, path: join(workflowsDir, f), workflow: true }));
  for (const d of readdirSync(actionsDir, { withFileTypes: true })) {
    if (!d.isDirectory()) continue;
    for (const f of ['action.yml', 'action.yaml']) {
      const path = join(actionsDir, d.name, f);
      if (existsSync(path)) files.push({ name: `.github/actions/${d.name}/${f}`, path, workflow: false });
    }
  }
  return files;
}

test('every third-party action is pinned to a full commit SHA', () => {
  const bad = yamlFiles().flatMap(({ name, path }) => unpinnedUses(name, readFileSync(path, 'utf8')));
  assert.deepEqual(bad, []);
});

test('every workflow declares a top-level permissions block', () => {
  const bad = yamlFiles()
    .filter(({ workflow, path }) => workflow && !hasTopLevelPermissions(readFileSync(path, 'utf8')))
    .map(({ name }) => name);
  assert.deepEqual(bad, []);
});

/**
 * Strip YAML quotes from every `uses:` value so the cache checks see quoted
 * and plain references alike (`uses: 'actions/cache@x'` == `uses: actions/cache@x`).
 */
export function unquoteUses(text) {
  return text.replace(/(uses:\s*)(['"])([^'"\n]*)\2/g, '$1$3');
}

/** Local composite actions that restore an Actions cache, directly or via a nested local action. */
export function cacheBearingActions(actions) {
  actions = Object.fromEntries(Object.entries(actions).map(([k, v]) => [k, unquoteUses(v)]));
  const local = (text) => [...text.matchAll(/uses:\s*\.\/\.github\/actions\/([\w-]+)/g)].map((m) => m[1]);
  const direct = (text) => /uses:\s*(actions\/cache(\/restore)?|Swatinem\/rust-cache|astral-sh\/setup-uv)@/.test(text.replace(/(^|\s)#.*$/gm, ''));
  const set = new Set(Object.keys(actions).filter((a) => direct(actions[a])));
  let grew = true;
  while (grew) {
    grew = false;
    for (const [a, text] of Object.entries(actions)) {
      if (!set.has(a) && local(text).some((n) => set.has(n))) {
        set.add(a);
        grew = true;
      }
    }
  }
  return set;
}

/** The `with:` block text of the step whose `uses:` is on line index i. */
function stepWith(lines, i) {
  const after = lines.slice(i + 1);
  const end = after.findIndex((n) => /^\s*-\s/.test(n) || /^\S/.test(n));
  return (end < 0 ? after : after.slice(0, end)).join('\n');
}

// setup-uv's own cache key has no scope prefix, so outside 'ci' it is off.
const UV_CACHE_GATE = "${{ inputs.cache-scope == 'ci' }}";
// Every cache step in a composite is gated on this, so release scope restores nothing (#2286).
const CI_GATE = "inputs.cache-scope == 'ci'";

/** The whole step (from its `- ` line to the next step) containing line index i. */
function stepAround(lines, i) {
  let start = i;
  while (start > 0 && !/^\s*-\s/.test(lines[start])) start--;
  const indent = lines[start].search(/-/);
  let end = start + 1;
  while (end < lines.length && !(lines[end].search(/\S/) <= indent && lines[end].trim())) end++;
  return lines.slice(start, end).join('\n');
}

/**
 * Release/publish cache rules (#2286): a release job restores no cache at
 * all (actions/cache extracts with `tar -P`, so a poisoned entry can overwrite
 * files outside its path, including any verifier). Flags direct
 * cache restores, `cache:` inputs of setup-* actions, an engine-wasm-pkg that
 * runs rust-cache, and any cache-bearing local action without
 * `cache-scope: release`.
 */
/** Actions whose cache is ON unless an input turns it off: [name, uses-regex, off-input]. */
export const DEFAULT_ON_CACHE_ACTIONS = [
  ['setup-uv', /uses:\s*astral-sh\/setup-uv@/, 'enable-cache'],
];

/**
 * Actions that restore an unscoped cache no input can switch off, so a release
 * job must not use them at all. mlugg/setup-zig always restores its compiler
 * tarball from `setup-zig-tarball-<name>` and runs it unverified on a hit
 * (minisign is only checked on download); `use-cache` only covers the Zig
 * global cache (#2286).
 */
export const ALWAYS_CACHE_ACTIONS = [['setup-zig', /uses:\s*mlugg\/setup-zig@/]];

export function releaseCacheUses(text, cacheBearing) {
  const bad = [];
  const lines = unquoteUses(text).split('\n');
  lines.forEach((line, i) => {
    const l = line.replace(/(^|\s)#.*$/, '');
    if (/uses:\s*Swatinem\/rust-cache@/.test(l)) bad.push(`line ${i + 1}: Swatinem/rust-cache`);
    if (/uses:\s*actions\/cache(\/restore)?@/.test(l)) bad.push(`line ${i + 1}: actions/cache`);
    if (/^\s*cache:\s*\S/.test(l)) bad.push(`line ${i + 1}: ${l.trim()}`);
    if (/^\s*rust-cache:\s*['"]?true/.test(l)) bad.push(`line ${i + 1}: rust-cache: true`);
    // Setup actions that cache by default (keyed without any scope), so a
    // release job must switch each off explicitly (#2286).
    for (const [name, re, input] of DEFAULT_ON_CACHE_ACTIONS) {
      if (re.test(l) && !new RegExp(`^\\s*${input}:\\s*['"]?false['"]?\\s*$`, 'm').test(stepWith(lines, i))) {
        bad.push(`line ${i + 1}: ${name} without ${input}: false`);
      }
    }
    for (const [name, re] of ALWAYS_CACHE_ACTIONS) {
      if (re.test(l)) bad.push(`line ${i + 1}: ${name} (always restores an unscoped cache)`);
    }
    const m = l.match(/uses:\s*\.\/\.github\/actions\/([\w-]+)/);
    if (!m) return;
    const w = stepWith(lines, i);
    if (m[1] === 'engine-wasm-pkg' && !/rust-cache:\s*['"]?false/.test(w)) {
      bad.push(`line ${i + 1}: engine-wasm-pkg without rust-cache: 'false'`);
    }
    if (cacheBearing.has(m[1]) && !/^\s*cache-scope:\s*['"]?release['"]?\s*$/m.test(w)) {
      bad.push(`line ${i + 1}: ${m[1]} without cache-scope: release`);
    }
  });
  return bad;
}

/**
 * Split an `if:` expression into its top-level `&&` conjuncts (whitespace-trimmed).
 * Returns [] (fail closed) for a top-level `||`, unbalanced parentheses, or a
 * conjunct wrapped in parentheses that itself contains `||`, so a gate hidden
 * behind any disjunction — `(gate || x)`, `gate || x`, nested — never counts.
 */
export function topLevelConjuncts(expr) {
  const parts = [];
  let depth = 0;
  let start = 0;
  for (let i = 0; i < expr.length; i++) {
    const c = expr[i];
    if (c === '(') depth++;
    else if (c === ')' && --depth < 0) return [];
    else if (depth === 0 && expr.startsWith('||', i)) return [];
    else if (depth === 0 && expr.startsWith('&&', i)) {
      parts.push(expr.slice(start, i).trim());
      start = i + 2;
      i++;
    }
  }
  if (depth !== 0) return [];
  parts.push(expr.slice(start).trim());
  return parts;
}

/** Cache-bearing composite rules: every cache step is gated on the ci scope and the scope is forwarded. */
export function unscopedActionCaches(name, text, cacheBearing) {
  const bad = [];
  if (!/^\s{2}cache-scope:\s*$/m.test(text) || !/default:\s*'ci'/.test(text)) bad.push(`${name}: no cache-scope input defaulting to 'ci'`);
  const lines = unquoteUses(text).split('\n');
  lines.forEach((line, i) => {
    if (/uses:\s*(actions\/cache(\/restore)?|Swatinem\/rust-cache)@/.test(line.replace(/(^|\s)#.*$/, ''))) {
      const cond = stepAround(lines, i).match(/^\s*(?:-\s+)?if:\s*(.*)$/m);
      // The gate must be a top-level conjunct, not hidden behind an `||`.
      if (!cond || !topLevelConjuncts(cond[1]).includes(CI_GATE)) {
        bad.push(`${name}:${i + 1}: cache step not gated on the ci scope`);
      }
    }
    if (/uses:\s*astral-sh\/setup-uv@/.test(line) && !stepWith(lines, i).includes(`enable-cache: ${UV_CACHE_GATE}`)) {
      bad.push(`${name}:${i + 1}: setup-uv cache not gated on the ci scope`);
    }
    const m = line.match(/uses:\s*\.\/\.github\/actions\/([\w-]+)/);
    if (m && cacheBearing.has(m[1]) && !/cache-scope:\s*\$\{\{\s*inputs\.cache-scope\s*\}\}/.test(stepWith(lines, i))) {
      bad.push(`${name}:${i + 1}: ${m[1]} does not forward cache-scope`);
    }
  });
  return bad;
}

function loadActions() {
  // Reuse yamlFiles() so action.yml and action.yaml composites get identical checks.
  return Object.fromEntries(
    yamlFiles()
      .filter((f) => !f.workflow)
      .map((f) => [f.name.split('/')[2], readFileSync(f.path, 'utf8')]),
  );
}

const isRelease = (name) => /\/(release|publish)-[^/]+$/.test(name);

test('release and publish workflows restore no cache', () => {
  const bearing = cacheBearingActions(loadActions());
  const bad = yamlFiles()
    .filter(({ workflow, name }) => workflow && isRelease(name))
    .flatMap(({ name, path }) => releaseCacheUses(readFileSync(path, 'utf8'), bearing).map((b) => `${name} ${b}`));
  assert.deepEqual(bad, []);
});

test('cache-bearing composite actions gate every cache step on the ci scope and forward it', () => {
  const actions = loadActions();
  const bearing = cacheBearingActions(actions);
  assert.ok(bearing.has('build-tools') && bearing.has('engine-wasm-pkg'), 'cache-bearing detection is not vacuous');
  const bad = [...bearing].flatMap((a) => unscopedActionCaches(a, actions[a], bearing));
  assert.deepEqual(bad, []);
});

test('only release and publish workflows write the release cache scope', () => {
  const bad = yamlFiles()
    .filter(({ name }) => !isRelease(name))
    .flatMap(({ name, path }) =>
      readFileSync(path, 'utf8')
        .split('\n')
        .flatMap((l, i) => (/^\s*cache-scope:\s*['"]?release/.test(l) ? [`${name}:${i + 1}`] : [])),
    );
  assert.deepEqual(bad, []);
});

test('the release-cache guard flags every CI-shared cache shape', () => {
  const bearing = new Set(['build-tools', 'engine-wasm-pkg']);
  const yml = [
    '      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2',
    '          cache: maven',
    '      # - uses: Swatinem/rust-cache@v2',
    '      - uses: ./.github/actions/engine-wasm-pkg',
    '      - uses: ./.github/actions/engine-wasm-pkg',
    '        with:',
    "          rust-cache: 'false'",
    '          cache-scope: release',
    '          cache: npm',
    '      - uses: actions/cache@0057852bfaa89a56745cba8c7296529d2fc39830 # v4',
    '      - uses: ./.github/actions/build-tools',
    '        with:',
    '          cache-scope: ci',
    '      - uses: ./.github/actions/build-tools',
    '        with:',
    '          cache-scope: release',
    '      - uses: ./.github/actions/assert-release-ref',
    '      - uses: astral-sh/setup-uv@37802adc94f370d6bfd71619e3f0bf239e1f3b78 # v7',
    '      - uses: astral-sh/setup-uv@37802adc94f370d6bfd71619e3f0bf239e1f3b78 # v7',
    '        with:',
    "          enable-cache: 'false'",
    '      - uses: mlugg/setup-zig@d1434d08867e3ee9daa34448df10607b98908d29 # v2',
    '        with:',
    '          version: 0.13.0',
    '      - uses: mlugg/setup-zig@d1434d08867e3ee9daa34448df10607b98908d29 # v2',
    '        with:',
    '          use-cache: false',
  ].join('\n');
  assert.deepEqual(releaseCacheUses(yml, bearing), [
    'line 1: Swatinem/rust-cache',
    'line 2: cache: maven',
    "line 4: engine-wasm-pkg without rust-cache: 'false'",
    'line 4: engine-wasm-pkg without cache-scope: release',
    'line 9: cache: npm',
    'line 10: actions/cache',
    'line 11: build-tools without cache-scope: release',
    'line 18: setup-uv without enable-cache: false',
    'line 22: setup-zig (always restores an unscoped cache)',
    'line 25: setup-zig (always restores an unscoped cache)',
  ]);
});

test('the action-scope guard flags ungated cache steps and unforwarded scope', () => {
  const actions = {
    leaf: 'uses: actions/cache@x\n',
    mid: 'uses: ./.github/actions/leaf\n',
    top: 'uses: ./.github/actions/mid\n',
    plain: 'uses: actions/checkout@x\n',
  };
  assert.deepEqual([...cacheBearingActions(actions)].sort(), ['leaf', 'mid', 'top']);
  const text = [
    'inputs:',
    '  cache-scope:',
    "    default: 'ci'",
    '    - uses: actions/cache@x',
    `    - if: ${CI_GATE}`,
    '      uses: actions/cache@x',
    "    - if: inputs.x == 'y' || inputs.cache-scope == 'ci'",
    '      uses: Swatinem/rust-cache@x',
    `    - if: (inputs.a || inputs.b) && ${CI_GATE}`,
    '      uses: Swatinem/rust-cache@x',
    `    - if: (${CI_GATE} || inputs.mold == 'true')`,
    '      uses: actions/cache@x',
    `    - if: ${CI_GATE} && (inputs.a) || inputs.b`,
    '      uses: actions/cache@x',
    `    - if: ((${CI_GATE}) || inputs.b) && inputs.c`,
    '      uses: actions/cache@x',
    `    - if: ${CI_GATE}) || (inputs.b`,
    '      uses: actions/cache@x',
    '    - uses: ./.github/actions/leaf',
    '    - uses: ./.github/actions/leaf',
    '      with:',
    '        cache-scope: ${{ inputs.cache-scope }}',
    '    - uses: astral-sh/setup-uv@x',
    '    - uses: astral-sh/setup-uv@x',
    '      with:',
    `        enable-cache: ${UV_CACHE_GATE}`,
  ].join('\n');
  assert.deepEqual(unscopedActionCaches('a', text, new Set(['leaf'])), [
    'a:4: cache step not gated on the ci scope',
    'a:8: cache step not gated on the ci scope',
    'a:12: cache step not gated on the ci scope',
    'a:14: cache step not gated on the ci scope',
    'a:16: cache step not gated on the ci scope',
    'a:18: cache step not gated on the ci scope',
    'a:19: leaf does not forward cache-scope',
    'a:23: setup-uv cache not gated on the ci scope',
  ]);
  assert.deepEqual(unscopedActionCaches('b', 'uses: actions/cache@x\n', new Set()), [
    "b: no cache-scope input defaulting to 'ci'",
    'b:1: cache step not gated on the ci scope',
  ]);
});

test('quoted uses: references are caught by every cache check', () => {
  for (const q of ["'", '"']) {
    assert.deepEqual([...cacheBearingActions({ leaf: `uses: ${q}actions/cache@x${q}\n`, top: `uses: ${q}./.github/actions/leaf${q}\n` })].sort(), ['leaf', 'top']);
    assert.deepEqual(releaseCacheUses(`      - uses: ${q}actions/cache@x${q} # v4\n`, new Set()), ['line 1: actions/cache']);
    assert.deepEqual(releaseCacheUses(`      - uses: ${q}./.github/actions/leaf${q}\n`, new Set(['leaf'])), ['line 1: leaf without cache-scope: release']);
    const comp = "inputs:\n  cache-scope:\n    default: 'ci'\nruns:\n  steps:\n" + `    - uses: ${q}./.github/actions/leaf${q}\n`;
    assert.deepEqual(unscopedActionCaches('c', comp, new Set(['leaf'])), ['c:6: leaf does not forward cache-scope']);
  }
});

test('the guard rejects tag, branch and comment-less refs and accepts pins', () => {
  const sha = 'fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09';
  const yml = [
    '      - uses: actions/checkout@v5',
    '      - uses: dtolnay/rust-toolchain@master',
    `      - uses: actions/checkout@${sha}`,
    `      - uses: actions/checkout@${sha} # v5`,
    `        uses: 'actions/cache/save@${sha}' # v4`,
    '      - uses: ./.github/actions/build-tools',
    '      - uses: docker://alpine:3',
  ].join('\n');
  assert.deepEqual(unpinnedUses('w.yml', yml), [
    'w.yml:1: actions/checkout@v5 (not pinned to a 40-hex commit SHA)',
    'w.yml:2: dtolnay/rust-toolchain@master (not pinned to a 40-hex commit SHA)',
    `w.yml:3: actions/checkout@${sha} (missing trailing "# <version>" comment)`,
    'w.yml:7: docker://alpine:3 (docker image not pinned by digest)',
  ]);
  assert.equal(hasTopLevelPermissions('on: push\njobs:\n  a:\n    permissions:\n      contents: read\n'), false);
  assert.equal(hasTopLevelPermissions('on: push\npermissions:\n  contents: read\njobs: {}\n'), true);
});

/**
 * Every `${{ ... }}` expression body in `line`. Quote-aware: a `}}` inside a
 * single-quoted expression string literal (`format('{0}}', x)`) does not end
 * the expression. An unterminated expression yields its remainder, so an
 * unrecognised shape is still inspected (fail closed).
 */
export function expressions(line) {
  const out = [];
  let i = line.indexOf('${{');
  while (i !== -1) {
    let j = i + 3;
    let q = false;
    while (j < line.length) {
      if (line[j] === "'") q = !q;
      else if (!q && line[j] === '}' && line[j + 1] === '}') break;
      j++;
    }
    out.push(line.slice(i + 3, j));
    i = line.indexOf('${{', j + 2);
  }
  return out;
}

/**
 * Canonical dotted form of an expression so the guard sees one spelling:
 * GitHub accepts bracket indexing (`inputs['tag']`, `github['event'].inputs`,
 * `steps['id'].outputs`) and whitespace around `.`, all of which would
 * otherwise slip past the dotted-path regexes.
 */
export function canonicalExpr(text) {
  return text
    .replace(/\s*\[\s*(['"])([\w-]+)\1\s*\]/g, '.$2')
    .replace(/\s*\.\s*/g, '.');
}

/**
 * True when a canonical expression reads caller/dispatch input in any form:
 * a member (`inputs.tag`), the whole object (`toJSON(inputs)`), or a dynamic
 * index (`inputs[matrix.k]`).
 */
const readsInput = (expr) => /github\.event\.inputs\b|(^|[^.\w])inputs\b/.test(expr);

/**
 * Script-injection guard (#2286): a value a dispatcher or caller controls must
 * reach shell code through `env:` and a quoted shell variable, never through a
 * `${{ }}` expression spliced into a `run:` script. Flags, inside `run:` blocks,
 * `${{ github.event.inputs.* }}`, `${{ inputs.* }}`, and `${{ steps.<id>.outputs.* }}`
 * where step `<id>` itself derives from `github.event.inputs` (laundering an
 * input through a step output does not make it safe).
 */

export function runInjections(name, text) {
  // Canonicalise per expression (never the raw text) so multi-line
  // expressions are normalised while line numbers stay intact.
  const lines = text.split('\n');
  // Steps (by id) whose own block references a dispatch input.
  // Iterated to a fixpoint: a step reading a tainted step's outputs is itself
  // tainted, so multi-hop laundering is caught.
  const blocks = [];
  for (let i = 0; i < lines.length; i++) {
    const m = lines[i].match(/^(\s*)(?:-\s+)?id:\s*['"]?([\w-]+)/);
    if (!m) continue;
    // Step block: from the nearest preceding "- " line to the next sibling "- ".
    let s = i;
    while (s > 0 && !/^\s*-\s/.test(lines[s])) s--;
    const ind = lines[s].match(/^(\s*)/)[1].length;
    let e = s + 1;
    while (e < lines.length && !(lines[e].trim() && lines[e].match(/^(\s*)/)[1].length <= ind)) e++;
    blocks.push([m[2], lines.slice(s, e).join('\n')]);
  }
  const tainted = new Set();
  for (let changed = true; changed; ) {
    changed = false;
    for (const [id, blk] of blocks) {
      if (tainted.has(id)) continue;
      const exprs = expressions(blk).map(canonicalExpr);
      const refs = exprs.flatMap((x) => [...x.matchAll(/steps\.([\w-]+)\.outputs/g)].map((o) => o[1]));
      if (exprs.some(readsInput) || refs.some((r) => tainted.has(r))) {
        tainted.add(id);
        changed = true;
      }
    }
  }
  const bad = [];
  for (let i = 0; i < lines.length; i++) {
    const m = lines[i].match(/^(\s*(?:-\s+)?)run:\s*(.*)$/);
    if (!m) continue;
    // Boundary is the `run:` key's own column (past any `- ` list marker), so a
    // sibling key such as `env:` after `- run:` is not scanned as shell code.
    const ind = m[1].length;
    const body = [[i, m[2]]];
    for (let j = i + 1; j < lines.length; j++) {
      if (lines[j].trim() && lines[j].match(/^(\s*)/)[1].length <= ind) break;
      body.push([j, lines[j]]);
    }
    // Scan the joined body, not line by line: an expression may span lines
    // (`${{` on one line, `inputs.x }}` on the next) and must still be seen.
    const joined = body.map(([, l]) => l).join('\n');
    const starts = [];
    for (let k = 0, off = 0; k < body.length; off += body[k][1].length + 1, k++) starts.push(off);
    let from = 0;
    for (const expr of expressions(joined)) {
      const at = joined.indexOf('${{', from);
      from = at + 3 + expr.length;
      let k = 0;
      while (k + 1 < starts.length && starts[k + 1] <= at) k++;
      const j = body[k][0];
      {
        const c = canonicalExpr(expr);
        const outs = [...c.matchAll(/steps\.([\w-]+)\.outputs/g)].map((o) => o[1]);
        if (readsInput(c) || outs.some((o) => tainted.has(o))) {
          bad.push(`${name}:${j + 1}: \${{${c.replace(/\s+/g, ' ')}}} interpolated into run:`);
        }
      }
    }
  }
  return bad;
}

test('no dispatch/caller input or input-derived output is interpolated into a run: script', () => {
  const bad = yamlFiles().flatMap(({ name, path }) => runInjections(name, readFileSync(path, 'utf8')));
  assert.deepEqual(bad, [], `script-injection sites:\n${bad.join('\n')}`);
});

test('the injection guard flags inputs, laundered outputs, and accepts env-passed values', () => {
  const wf = [
    'steps:',
    '  - id: old',
    '    env:',
    '      T: ${{ github.event.inputs.tag }}',
    '    run: echo "tag=$T" >> "$GITHUB_OUTPUT"',
    '  - id: safe',
    '    run: echo x=1 >> "$GITHUB_OUTPUT"',
    '  - run: |',
    '      go "${{ steps.old.outputs.tag }}"',
    '      go "${{ steps.safe.outputs.x }}"',
    '      go "${{ inputs.tool }}" "${{ github.event.inputs.seeds }}"',
    "      go \"${{ format('{0}}', inputs.fmt) }}\"",
    '      go "${{ steps.safe.outputs.x || steps.old.outputs.fb }}"',
    '  - env:',
    '      TAG: ${{ steps.old.outputs.tag }}',
    '    run: go "$TAG"',
    '  - run: echo "$TAG"',
    '    env:',
    "      TAG: '${{ inputs.tag }}'",
    '  - id: wc',
    '    env:',
    '      T: ${{ inputs.tag }}',
    '    run: echo "tag=$T" >> "$GITHUB_OUTPUT"',
    '  - run: echo "${{ steps.wc.outputs.tag }}"',
    '  - id: hop',
    '    env:',
    '      V: ${{ steps.wc.outputs.tag }}',
    '    run: echo "y=$V" >> "$GITHUB_OUTPUT"',
    '  - run: echo "${{ steps.hop.outputs.y }}"',
    '  - run: |',
    '      echo ok',
    '    env:',
    '      S: ${{ github.event.inputs.seeds }}',
    '  - run: |',
    '      echo "${{',
    '        inputs.multi }}"',
    "  - run: go \"${{ inputs['brk'] }}\" \"${{ github['event']['inputs'][\"seed\"] }}\"",
    "  - run: go \"${{ steps['old'].outputs['tag'] }}\" \"${{ inputs . sp }}\"",
    '  - run: |',
    '      go "${{ inputs',
    '        .nl }}" "${{ inputs[',
    "        'nb'] }}\"",
    '  - run: go "${{ toJSON(inputs) }}" "${{ toJSON(github.event.inputs) }}" "${{ inputs[matrix.k] }}"',
    '  - id: whole',
    '    env:',
    '      J: ${{ toJSON(inputs) }}',
    '    run: echo "j=$J" >> "$GITHUB_OUTPUT"',
    '  - run: echo "${{ steps.whole.outputs.j }}" inputs',
  ].join('\n');
  const bad = runInjections('w', wf);
  assert.equal(bad.length, 18, bad.join('\n'));
  assert.match(bad[12], /w:40: .*inputs\.nl/);
  assert.match(bad[13], /w:41: .*inputs\.nb/);
  assert.match(bad[14], /toJSON\(inputs\)/);
  assert.match(bad[15], /toJSON\(github\.event\.inputs\)/);
  assert.match(bad[16], /inputs\[matrix\.k\]/);
  assert.match(bad[17], /steps\.whole/);
  assert.match(bad[8], /inputs\.brk/);
  assert.match(bad[9], /github\.event\.inputs\.seed/);
  assert.match(bad[10], /steps\.old\.outputs\.tag/);
  assert.match(bad[11], /inputs\.sp/);
  assert.match(bad[0], /w:9: .*steps\.old/);
  assert.match(bad[1], /inputs\.tool/);
  assert.match(bad[2], /github\.event\.inputs\.seeds/);
  assert.match(bad[3], /inputs\.fmt/);
  assert.match(bad[4], /steps\.old\.outputs\.fb/);
  assert.match(bad[5], /steps\.wc/);
  assert.match(bad[6], /steps\.hop/);
  assert.match(bad[7], /w:35: .*inputs\.multi/);
});

test('no workflow or action uses malformed ${{{{ expressions or shell eval', () => {
  const bad = yamlFiles().flatMap(({ name, path }) => {
    const text = readFileSync(path, 'utf8');
    const hits = [];
    if (text.includes('{{{{')) hits.push(`${name}: malformed \${{{{ expression`);
    if (/(^|[\s;&|(`$])eval\s/m.test(text)) hits.push(`${name}: shell eval`);
    return hits;
  });
  assert.deepEqual(bad, []);
});

/**
 * Concurrency rule (#2768): a workflow triggered by `pull_request` must not let
 * its top-level concurrency cancel PR runs, running or pending.
 * - `cancel-in-progress` must be exactly `false` or exactly the known-safe
 *   `${{ github.event_name != 'pull_request' }}`. Anything else (e.g.
 *   `${{ github.event_name != 'pull_request' || true }}`) fails closed.
 * - The group must contain `github.run_id`. GitHub keeps only one pending run
 *   per group, so any shared group (head SHA, ref, PR number) lets a third
 *   overlapping run replace (cancel) the pending second one, even with
 *   `cancel-in-progress: false`. Fail closed: only the heavy workflows listed
 *   in PR_QUEUE_EXEMPT may use a deliberate shared per-PR queue.
 * Otherwise a duplicate run on the same head (`opened` then `ready_for_review`,
 * or a draft toggle) is cancelled, and its CANCELLED checks block the merge.
 */
const SAFE_CANCEL = new Set(['false', "${{ github.event_name != 'pull_request' }}"]);
// Heavy nightly/daily suites that intentionally queue per PR (one run at a time).
export const PR_QUEUE_EXEMPT = new Set([
  '.github/workflows/kani-nightly.yml',
  '.github/workflows/parity-camunda-daily.yml',
  '.github/workflows/parity-exhaustive-nightly.yml',
  '.github/workflows/parity-fuzz-nightly.yml',
  '.github/workflows/parity-identity-daily.yml',
  '.github/workflows/parity-mutation-nightly.yml',
  '.github/workflows/zeebe-conformance-nightly.yml',
  '.github/workflows/zeebe-fuzz-nightly.yml',
]);
/** True when a parsed `on:` value (string, list or map form) includes `pull_request`. */
export function triggersOnPullRequest(on) {
  if (typeof on === 'string') return on === 'pull_request';
  if (Array.isArray(on)) return on.includes('pull_request');
  if (on && typeof on === 'object') return Object.prototype.hasOwnProperty.call(on, 'pull_request');
  return false;
}

// Parsed with a YAML parser (#2959), not text patterns, so flow vs block style,
// string vs object `concurrency`, anchors/aliases/merge keys and list vs map
// `on` are all seen the way GitHub sees them.
export function prConcurrencyViolations(name, text, exempt = PR_QUEUE_EXEMPT) {
  let doc;
  try {
    doc = parseYaml(text, { merge: true, maxAliasCount: -1 });
  } catch (e) {
    return [`${name}: unparseable workflow YAML (${e.message})`];
  }
  if (!doc || typeof doc !== 'object' || !triggersOnPullRequest(doc.on)) return [];
  const conc = doc.concurrency;
  if (conc === undefined || conc === null) return [];
  let group;
  let cancelRaw;
  if (typeof conc === 'string') {
    group = conc;
    cancelRaw = false;
  } else if (typeof conc === 'object' && !Array.isArray(conc)) {
    group = conc.group;
    cancelRaw = conc['cancel-in-progress'] ?? false;
  } else {
    return [`${name}: concurrency has an unrecognised form (${JSON.stringify(conc)})`];
  }
  group = typeof group === 'string' ? group.trim() : String(group ?? '');
  const cancel = typeof cancelRaw === 'string' ? cancelRaw.trim() : String(cancelRaw);
  const bad = [];
  if (!SAFE_CANCEL.has(cancel)) bad.push(`${name}: cancel-in-progress (${cancel}) can cancel pull_request runs`);
  // For `event_name == 'pull_request' && A || B`, run_id must be in the PR branch A:
  // run_id only in the non-PR fallback B still gives PRs a shared group.
  const ternary = group.match(/github\.event_name\s*==\s*'pull_request'\s*&&([\s\S]*?)\|\|/);
  const prBranch = ternary ? ternary[1] : group;
  if (!/github\.run_id\b/.test(prBranch) && !exempt.has(name)) {
    bad.push(`${name}: concurrency group (${group}) is shared across runs, so a newer run replaces a pending one; key PR runs by github.run_id`);
  }
  return bad;
}

test('pull_request concurrency never cancels a duplicate run on the same head (#2768)', () => {
  const bad = yamlFiles()
    .filter((f) => f.workflow)
    .flatMap((f) => prConcurrencyViolations(f.name, readFileSync(f.path, 'utf8')));
  assert.deepEqual(bad, []);
});

test('the PR-concurrency guard flags PR-cancelling concurrency and accepts non-cancelling concurrency', () => {
  const on = 'on:\n  pull_request:\n    types: [opened]\n';
  assert.equal(prConcurrencyViolations('a', `${on}concurrency:\n  group: ci-\${{ github.run_id }}\n  cancel-in-progress: true\n`).length, 1);
  assert.equal(
    prConcurrencyViolations('b', `${on}concurrency:\n  group: x-\${{ github.run_id }}\n  cancel-in-progress: \${{ github.event_name == 'pull_request' }}\n`).length,
    1,
  );
  assert.deepEqual(
    prConcurrencyViolations('c', `${on}concurrency:\n  group: x-\${{ github.run_id }}\n  cancel-in-progress: \${{ github.event_name != 'pull_request' }}\n`),
    [],
  );
  // Fail closed on an expression that merely contains the safe clause.
  assert.equal(
    prConcurrencyViolations('e', `${on}concurrency:\n  group: x-\${{ github.run_id }}\n  cancel-in-progress: \${{ github.event_name != 'pull_request' || true }}\n`).length,
    1,
  );
  // Head-SHA keying lets a third run replace the pending second run.
  assert.equal(
    prConcurrencyViolations('f', `${on}concurrency:\n  group: x-\${{ github.event.pull_request.head.sha }}\n  cancel-in-progress: false\n`).length,
    1,
  );
  // A shared ref group fails even without cancel-in-progress (third run replaces the pending second).
  assert.equal(
    prConcurrencyViolations('h', `${on}concurrency:\n  group: ci-\${{ github.ref }}\n  cancel-in-progress: false\n`).length,
    1,
  );
  // run_id only in the non-PR fallback branch still shares a per-PR group.
  assert.equal(
    prConcurrencyViolations('i', `${on}concurrency:\n  group: \${{ github.event_name == 'pull_request' && format('x-{0}', github.event.pull_request.number) || format('x-{0}', github.run_id) }}\n  cancel-in-progress: false\n`).length,
    1,
  );
  assert.deepEqual(
    prConcurrencyViolations('j', `${on}concurrency:\n  group: \${{ github.event_name == 'pull_request' && format('x-{0}-{1}', github.event.pull_request.number, github.run_id) || format('x-{0}', github.ref) }}\n  cancel-in-progress: false\n`),
    [],
  );
  // A per-PR queue fails unless the workflow is explicitly exempt.
  const queue = `${on}concurrency:\n  group: x-\${{ github.event.pull_request.number || 'main' }}\n  cancel-in-progress: false\n`;
  assert.equal(prConcurrencyViolations('g', queue).length, 1);
  assert.deepEqual(prConcurrencyViolations('g', queue, new Set(['g'])), []);
  // Every exemption names an existing workflow (no stale entries).
  const names = new Set(yamlFiles().filter((f) => f.workflow).map((f) => f.name));
  for (const n of PR_QUEUE_EXEMPT) assert.ok(names.has(n), `stale PR_QUEUE_EXEMPT entry ${n}`);
  assert.deepEqual(prConcurrencyViolations('d', `on:\n  push:\nconcurrency:\n  group: x\n  cancel-in-progress: true\n`), []);
});

// #2959: one fixture per YAML form that a text-pattern guard could miss.
test('the PR-concurrency guard sees every YAML trigger and concurrency form (#2959)', () => {
  const okConc = 'concurrency:\n  group: x-${{ github.run_id }}\n  cancel-in-progress: false\n';
  const badConc = 'concurrency:\n  group: x-${{ github.run_id }}\n  cancel-in-progress: true\n';
  // `on` forms: scalar string, block list, flow list, flow map, block map, quoted key.
  for (const on of [
    'on: pull_request\n',
    'on:\n  - push\n  - pull_request\n',
    'on: [push, pull_request]\n',
    'on: {pull_request: {types: [opened]}}\n',
    'on:\n  push:\n  pull_request:\n',
    '"on":\n  pull_request:\n',
  ]) {
    assert.equal(prConcurrencyViolations('t', on + badConc).length, 1, `missed on-form ${JSON.stringify(on)}`);
    assert.deepEqual(prConcurrencyViolations('t', on + okConc), [], `false positive on-form ${JSON.stringify(on)}`);
  }
  // Non-PR triggers in every form are ignored.
  for (const on of ['on: push\n', 'on: [push, schedule]\n', 'on: {push: {}}\n']) {
    assert.deepEqual(prConcurrencyViolations('t', on + badConc), []);
  }
  const on = 'on: [pull_request]\n';
  // String concurrency: the string is the group, cancel defaults to false.
  assert.equal(prConcurrencyViolations('s', `${on}concurrency: ci-\${{ github.ref }}\n`).length, 1);
  assert.deepEqual(prConcurrencyViolations('s', `${on}concurrency: ci-\${{ github.run_id }}\n`), []);
  // Flow-style concurrency map.
  assert.equal(prConcurrencyViolations('f', `${on}concurrency: {group: "x-\${{ github.run_id }}", cancel-in-progress: true}\n`).length, 1);
  assert.deepEqual(prConcurrencyViolations('f', `${on}concurrency: {group: "x-\${{ github.run_id }}", cancel-in-progress: false}\n`), []);
  // Keys in any order, comments, quoted values.
  assert.equal(
    prConcurrencyViolations('o', `${on}concurrency: # c\n  cancel-in-progress: 'true'\n  group: "x-\${{ github.run_id }}"\n`).length,
    1,
  );
  // Concurrency not at the top of the document / `on` after it.
  assert.equal(prConcurrencyViolations('r', `${badConc}name: r\non: pull_request\n`).length, 1);
  // Anchors, aliases and merge keys.
  assert.equal(
    prConcurrencyViolations('a', `x-c: &c\n  group: x-\${{ github.run_id }}\n  cancel-in-progress: true\n${on}concurrency: *c\n`).length,
    1,
  );
  assert.equal(
    prConcurrencyViolations('m', `x-c: &c\n  group: x-\${{ github.ref }}\n${on}concurrency:\n  <<: *c\n  cancel-in-progress: false\n`).length,
    1,
  );
  assert.equal(prConcurrencyViolations('p', `x-t: &t pull_request\non: [*t]\n${badConc}`).length, 1);
  // Block scalar group.
  assert.equal(prConcurrencyViolations('b', `${on}concurrency:\n  group: >-\n    ci-\${{ github.ref }}\n`).length, 1);
  // Unrecognised forms and invalid YAML fail closed.
  assert.equal(prConcurrencyViolations('l', `${on}concurrency: [a, b]\n`).length, 1);
  assert.equal(prConcurrencyViolations('y', `${on}concurrency: {group: [\n`).length, 1);
});

// Scheduled-suite PR trigger lint (#3068). A nightly/daily suite that also runs
// on pull_request must not run on every push (`synchronize`, the default when
// `types:` is absent): the fleet pushes many PR commits an hour, and each rerun
// spends the repository's shared GITHUB_TOKEN API quota, which then fails the
// site build on main and CodeQL on PRs.
export const SCHEDULED_PR_TYPES = ['opened', 'reopened', 'ready_for_review'];

/** Violations of the scheduled-suite PR trigger rule in one workflow text. */
export function scheduledPrTriggerViolations(name, text) {
  // Decode with the real YAML parser so no indentation, quoting or comment
  // layout can hide the trigger (#3068). A parse failure fails closed.
  let doc;
  try {
    doc = parseYaml(text);
  } catch (e) {
    return [`${name}: workflow is not valid YAML (${e.message})`];
  }
  if (!doc || typeof doc !== 'object') return [];
  // YAML 1.2 keeps `on` a string key; `true` covers a YAML 1.1 decoder.
  const on = Object.hasOwn(doc, 'on') ? doc.on : doc[true];
  // Sequence form (`on: [schedule, pull_request]`): pull_request is untyped.
  if (Array.isArray(on)) {
    return on.includes('schedule') && on.includes('pull_request')
      ? [`${name}: scheduled suite runs on every PR push (pull_request has no types:)`]
      : [];
  }
  if (!on || typeof on !== 'object') return [];
  if (!Object.hasOwn(on, 'schedule') || !Object.hasOwn(on, 'pull_request')) return [];
  const pr = on.pull_request;
  // Null (bare key) or a mapping without types: runs on every push.
  if (pr === null || pr === undefined) return [`${name}: scheduled suite runs on every PR push (pull_request has no types:)`];
  if (typeof pr !== 'object' || Array.isArray(pr)) {
    return [`${name}: scheduled suite pull_request must be a mapping with types:`];
  }
  // A missing, null or empty types list means GitHub's defaults (incl. synchronize).
  if (!Object.hasOwn(pr, 'types') || pr.types === null || (Array.isArray(pr.types) && pr.types.length === 0)) return [`${name}: scheduled suite runs on every PR push (pull_request has no types:)`];
  const got = Array.isArray(pr.types) ? pr.types : [pr.types];
  const extra = got.filter((t) => !SCHEDULED_PR_TYPES.includes(t));
  return extra.length ? [`${name}: scheduled suite pull_request types include ${extra.join(', ')}`] : [];
}

test('scheduled suites do not run on every PR push (#3068)', () => {
  const bad = yamlFiles()
    .filter((f) => f.workflow)
    .flatMap(({ name, path }) => scheduledPrTriggerViolations(name, readFileSync(path, 'utf8')));
  assert.deepEqual(bad, []);
});

test('scheduledPrTriggerViolations flags untyped and synchronize triggers', () => {
  const head = "on:\n  schedule:\n    - cron: '1 2 * * *'\n  pull_request:\n";
  assert.equal(scheduledPrTriggerViolations('a', `${head}    paths:\n      - 'x/**'\npermissions: {}\n`).length, 1);
  assert.equal(scheduledPrTriggerViolations('b', `${head}    types: [opened, synchronize]\npermissions: {}\n`).length, 1);
  assert.deepEqual(scheduledPrTriggerViolations('c', `${head}    # why\n    types: [opened, reopened, ready_for_review]\n    paths:\n      - 'x'\n`), []);
  // Trailing comment on the key line must not hide an untyped trigger.
  const sched = "on:\n  schedule:\n    - cron: '1 2 * * *'\n";
  assert.equal(scheduledPrTriggerViolations('e', `${sched}  pull_request: # PR validation\npermissions: {}\n`).length, 1);
  assert.deepEqual(scheduledPrTriggerViolations('e2', `${sched}  pull_request: # why\n    types: [opened]\n`), []);
  // Inline flow forms are rejected, not treated as absent.
  assert.equal(scheduledPrTriggerViolations('f', `${sched}  pull_request: {}\npermissions: {}\n`).length, 1);
  assert.equal(scheduledPrTriggerViolations('g', `${sched}  pull_request: {types: [opened, synchronize]}\n`).length, 1);
  assert.deepEqual(scheduledPrTriggerViolations('h', `${sched}  pull_request: {types: [opened]}\n`), []);
  // Any valid YAML layout must be seen: deeper indentation, quoted keys, block-list types.
  assert.equal(scheduledPrTriggerViolations('l', "on:\n    schedule:\n        - cron: '1 2 * * *'\n    pull_request:\n        paths: ['x']\n").length, 1);
  assert.equal(scheduledPrTriggerViolations('m', `${sched}  'pull_request':\n    paths: ['x']\n`).length, 1);
  assert.equal(scheduledPrTriggerViolations('n', `"on":\n  "schedule":\n    - cron: '1'\n  "pull_request":\n    types:\n      - synchronize\n`).length, 1);
  assert.equal(scheduledPrTriggerViolations('o', `${sched}  pull_request:\n    types: synchronize\n`).length, 1);
  assert.equal(scheduledPrTriggerViolations('p', `${sched}  pull_request: [x]\n`).length, 1);
  // Sequence form and empty/null types mean the default types (incl. synchronize).
  assert.equal(scheduledPrTriggerViolations('q', 'on: [schedule, pull_request]\n').length, 1);
  assert.deepEqual(scheduledPrTriggerViolations('q2', 'on: [schedule, push]\n'), []);
  assert.equal(scheduledPrTriggerViolations('r', `${sched}  pull_request:\n    types: []\n`).length, 1);
  assert.equal(scheduledPrTriggerViolations('s', `${sched}  pull_request:\n    types:\n`).length, 1);
  // Comments on the `on:` line or unindented between keys must not bypass (#3068).
  assert.equal(scheduledPrTriggerViolations('i', `on: # nightly\n  schedule:\n    - cron: '1 2 * * *'\n  pull_request:\n    types: [opened, synchronize]\n`).length, 1);
  assert.equal(scheduledPrTriggerViolations('j', `on:\n  schedule:\n    - cron: '1 2 * * *'\n# note\n  pull_request:\n    types: [opened, synchronize]\n`).length, 1);
  assert.equal(scheduledPrTriggerViolations('k', `on:\n  schedule:\n    - cron: '1 2 * * *'\n  pull_request:\n# note\n    types: [opened, synchronize]\n`).length, 1);
  // Not scheduled: CI-style per-PR workflows are out of scope for this rule.
  assert.deepEqual(scheduledPrTriggerViolations('d', 'on:\n  pull_request:\n  push:\n'), []);
});
