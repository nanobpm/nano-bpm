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
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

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
const SCOPE_PREFIX = "${{ inputs.cache-scope != 'ci' && format('{0}-', inputs.cache-scope) || '' }}";

/**
 * Release/publish cache rules (#2286): a release job restores only caches
 * under the release-scoped key prefix, which CI never writes. Flags direct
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

/** Cache-bearing composite rules: every cache key is scope-prefixed and the scope is forwarded. */
export function unscopedActionCaches(name, text, cacheBearing) {
  const bad = [];
  if (!/^\s{2}cache-scope:\s*$/m.test(text) || !/default:\s*'ci'/.test(text)) bad.push(`${name}: no cache-scope input defaulting to 'ci'`);
  const lines = unquoteUses(text).split('\n');
  lines.forEach((line, i) => {
    if (/^\s*key:\s*/.test(line) && !line.includes(`key: ${SCOPE_PREFIX}`)) bad.push(`${name}:${i + 1}: cache key not scope-prefixed`);
    if (/^\s*restore-keys:/.test(line)) {
      for (let j = i + 1; j < lines.length && !/^\s*[\w-]+:/.test(lines[j]) && !/^\s*-\s/.test(lines[j]); j++) {
        if (lines[j].trim() && !lines[j].trim().startsWith('#') && !lines[j].trim().startsWith(SCOPE_PREFIX)) bad.push(`${name}:${j + 1}: restore key not scope-prefixed`);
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

test('release and publish workflows restore only release-scoped caches', () => {
  const bearing = cacheBearingActions(loadActions());
  const bad = yamlFiles()
    .filter(({ workflow, name }) => workflow && isRelease(name))
    .flatMap(({ name, path }) => releaseCacheUses(readFileSync(path, 'utf8'), bearing).map((b) => `${name} ${b}`));
  assert.deepEqual(bad, []);
});

test('cache-bearing composite actions prefix every key with the cache scope and forward it', () => {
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

test('the action-scope guard flags unprefixed keys, restore keys and unforwarded scope', () => {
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
    '      uses: actions/cache@x',
    '      with:',
    '        key: tools-v1',
    `        key: ${SCOPE_PREFIX}tools-v1`,
    '        restore-keys: |',
    '          tools-',
    `          ${SCOPE_PREFIX}tools-`,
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
    'a:6: cache key not scope-prefixed',
    'a:9: restore key not scope-prefixed',
    'a:11: leaf does not forward cache-scope',
    'a:15: setup-uv cache not gated on the ci scope',
  ]);
  assert.deepEqual(unscopedActionCaches('b', 'uses: actions/cache@x\n', new Set()), ["b: no cache-scope input defaulting to 'ci'"]);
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

// Release jobs must not run a cached executable unless its digest is pinned
// (#2286): a compromised main-branch run cannot write the release scope, but
// pinning the digests also covers a poisoned release-scoped entry.
const digestsFile = join(root, '.github', 'cached-tool-digests.txt');
const verifier = join(root, 'scripts', 'verify-cached-tools.sh');

test('release-scoped tool caches are verified against pinned digests', () => {
  const cargoTool = readFileSync(join(actionsDir, 'cargo-tool', 'action.yml'), 'utf8');
  assert.match(cargoTool, /verify-cached-tools\.sh/);
  assert.match(cargoTool, /if: inputs\.cache-scope != 'ci' && steps\.cache\.outputs\.cache-hit == 'true'/);
  assert.match(cargoTool, /if: steps\.cache\.outputs\.cache-hit != 'true' \|\| steps\.verify\.outcome == 'failure'/);
  // Every install/retry/back-off step gated on a cache miss must also run when
  // verification wiped the restored binary, or a failed first fetch is never retried.
  const missGated = cargoTool.split('\n').filter((l) => /if:.*cache-hit != 'true'/.test(l));
  assert.ok(missGated.length >= 3, 'expected first, back-off and retry steps');
  for (const l of missGated) {
    assert.match(l, /\(?steps\.cache\.outputs\.cache-hit != 'true' \|\| steps\.verify\.outcome == 'failure'\)?/, `step lacks reinstall-on-verify-failure: ${l.trim()}`);
    if (/first\.outcome/.test(l)) assert.match(l, /\(steps\.cache\.outputs\.cache-hit != 'true' \|\| steps\.verify\.outcome == 'failure'\) && /, l.trim());
  }
  const wasmPack = readFileSync(join(actionsDir, 'wasm-pack-cache', 'action.yml'), 'utf8');
  assert.match(wasmPack, /Cache the wasm-pack binary\n\s+if: inputs\.cache-scope == 'ci'/);
  assert.match(wasmPack, /if: inputs\.cache-scope != 'ci'\n[\s\S]*verify-cached-tools\.sh[\s\S]*nanobpm-wasm-pack/);
});

test('a tolerated verifier failure is always followed by a fail-hard cache removal', () => {
  for (const name of ['cargo-tool', 'wasm-pack-cache']) {
    const text = readFileSync(join(actionsDir, name, 'action.yml'), 'utf8');
    const v = text.indexOf('verify-cached-tools.sh');
    assert.ok(v > 0, `${name}: no verifier step`);
    const rest = text.slice(v);
    const guard = rest.match(/- name: Ensure a rejected cache was removed\n\s+if: steps\.verify\.outcome == 'failure'\n([\s\S]*?)(?=\n    - |$)/);
    assert.ok(guard, `${name}: verifier failure is not followed by a removal guard`);
    assert.doesNotMatch(guard[1], /continue-on-error/, `${name}: removal guard must fail the job`);
    assert.match(guard[1], /rm -rf -- "\$rejected"[\s\S]*exit 1/, `${name}: guard must exit 1 if the cache survives`);
    assert.ok(rest.indexOf('Ensure a rejected cache was removed') < rest.search(/install-action|make install-wasm-pack/), `${name}: guard must precede install`);
  }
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

test('verify-cached-tools discards paths even when mktemp fails', () => {
  const dir = mkdtempSync(join(tmpdir(), 'verify-cached-tools-'));
  try {
    const tool = join(dir, 'tool');
    writeFileSync(tool, 'x');
    const r = spawnSync('bash', [verifier, digestsFile, 'scope', tool], {
      env: { ...process.env, TMPDIR: join(dir, 'does-not-exist') },
    });
    assert.notEqual(r.status, 0);
    assert.ok(!existsSync(tool), 'unverified tool survived a mktemp failure');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('every cargo-tool pinned in a release workflow has a digest for each runner it uses', () => {
  const digests = readFileSync(digestsFile, 'utf8');
  for (const line of digests.split('\n')) {
    if (!line.trim() || line.startsWith('#')) continue;
    assert.match(line, /^\S+ [0-9a-f]{64} \S+$/, `malformed digest line: ${line}`);
  }
  const text = readFileSync(join(workflowsDir, 'publish-c8ctl-binaries.yml'), 'utf8');
  const m = text.match(/uses: \.\/\.github\/actions\/cargo-tool\n\s+with:[\s\S]*?tool: (\S+)\n\s+version: '?([\d.]+)'?/);
  assert.ok(m, 'publish-c8ctl-binaries.yml cargo-tool step not found');
  assert.ok(digests.includes(`cargo-tool:${m[1]}@${m[2]}:Linux-X64 `), `no pinned digest for ${m[1]}@${m[2]}`);
});

function runVerifier(files, { manifest = true, chmodSub = false, fifo = null, env = {} } = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'verify-cached-tools-'));
  try {
    const tools = join(dir, 'tools');
    mkdirSync(join(tools, 'sub'), { recursive: true });
    for (const [name, body] of Object.entries(files)) writeFileSync(join(tools, name), body);
    const ok = createHash('sha256').update('good').digest('hex');
    if (manifest) writeFileSync(join(dir, 'm.txt'), `# c\nscope ${ok} tool\nother ${createHash('sha256').update('evil').digest('hex')} tool\n`);
    if (fifo) spawnSync('mkfifo', [join(tools, fifo)]);
    if (chmodSub) chmodSync(join(tools, 'sub'), 0o000);
    const r = spawnSync('bash', [verifier, join(dir, 'm.txt'), 'scope', tools], { encoding: 'utf8', env: { ...process.env, ...env } });
    return { status: r.status, kept: existsSync(tools) };
  } finally {
    if (chmodSub && existsSync(join(dir, 'tools', 'sub'))) chmodSync(join(dir, 'tools', 'sub'), 0o755);
    rmSync(dir, { recursive: true, force: true });
  }
}

test('verify-cached-tools accepts only pinned digests and wipes anything else', () => {
  assert.deepEqual(runVerifier({ tool: 'good' }), { status: 0, kept: true });
  // fail closed: nothing restored means nothing verified -> reinstall
  assert.deepEqual(runVerifier({}), { status: 1, kept: false });
  // fail closed: missing manifest
  assert.deepEqual(runVerifier({ tool: 'good' }, { manifest: false }), { status: 1, kept: false });
  // tampered binary
  assert.deepEqual(runVerifier({ tool: 'evil' }), { status: 1, kept: false });
  // pinned digest, but only for a different scope
  assert.deepEqual(runVerifier({ 'sub/tool': 'evil' }), { status: 1, kept: false });
  // pinned digest under a different file name
  assert.deepEqual(runVerifier({ tool: 'good', other: 'good' }), { status: 1, kept: false });
});

test('verify-cached-tools rejects FIFOs and other non-regular entries', () => {
  assert.deepEqual(runVerifier({ tool: 'good' }, { fifo: 'wasm-bindgen' }), { status: 1, kept: false });
});

test('verify-cached-tools drops only empty top-level lock metadata when asked (warm wasm-pack cache)', () => {
  const drop = { env: { DROP_EMPTY_TOPLEVEL_LOCKS: '1' } };
  assert.deepEqual(runVerifier({ tool: 'good', '.tool-abc.lock': '' }, drop), { status: 0, kept: true });
  assert.deepEqual(runVerifier({ tool: 'good', '.tool-abc.lock': '' }), { status: 1, kept: false });
  assert.deepEqual(runVerifier({ tool: 'good', '.tool-abc.lock': 'x' }, drop), { status: 1, kept: false });
  assert.deepEqual(runVerifier({ tool: 'good', 'sub/.tool-abc.lock': '' }, drop), { status: 1, kept: false });
  const wasmPack = readFileSync(join(actionsDir, 'wasm-pack-cache', 'action.yml'), 'utf8');
  assert.match(wasmPack, /DROP_EMPTY_TOPLEVEL_LOCKS: '1'/);
});

test('verify-cached-tools fails closed on a missing path and on find errors', () => {
  const dir = mkdtempSync(join(tmpdir(), 'verify-cached-tools-'));
  try {
    const ok = createHash('sha256').update('good').digest('hex');
    writeFileSync(join(dir, 'm.txt'), `scope ${ok} tool\n`);
    const r = spawnSync('bash', [verifier, join(dir, 'm.txt'), 'scope', join(dir, 'absent')], { encoding: 'utf8' });
    assert.equal(r.status, 1);
    const ln = join(dir, 'link');
    symlinkSync(join(dir, 'm.txt'), ln);
    const s = spawnSync('bash', [verifier, join(dir, 'm.txt'), 'scope', ln], { encoding: 'utf8' });
    assert.equal(s.status, 1);
    assert.ok(!existsSync(ln));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
  if (process.getuid && process.getuid() !== 0) {
    // unreadable subdir -> find exits non-zero -> must not pass
    assert.deepEqual(runVerifier({ tool: 'good' }, { chmodSub: true }), { status: 1, kept: false });
  }
});
