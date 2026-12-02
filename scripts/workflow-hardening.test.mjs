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

/** Caches main-branch CI can write, restored by a release/publish workflow. */
export function releaseCacheUses(text) {
  const bad = [];
  text.split('\n').forEach((line, i) => {
    const l = line.replace(/(^|\s)#.*$/, '');
    if (/uses:\s*Swatinem\/rust-cache@/.test(l)) bad.push(`line ${i + 1}: Swatinem/rust-cache`);
    if (/^\s*cache:\s*['"]?maven/.test(l)) bad.push(`line ${i + 1}: cache: maven`);
    if (/^\s*rust-cache:\s*['"]?true/.test(l)) bad.push(`line ${i + 1}: rust-cache: true`);
    if (/uses:\s*\.\/\.github\/actions\/engine-wasm-pkg/.test(l)) {
      // engine-wasm-pkg runs rust-cache unless the caller opts out.
      const after = text.split('\n').slice(i + 1);
      const end = after.findIndex((n) => /^\s*-\s/.test(n));
      const rest = (end < 0 ? after : after.slice(0, end)).join('\n');
      if (!/rust-cache:\s*['"]?false/.test(rest)) bad.push(`line ${i + 1}: engine-wasm-pkg without rust-cache: 'false'`);
    }
  });
  return bad;
}

test('release and publish workflows do not restore CI-writable build caches', () => {
  const bad = yamlFiles()
    .filter(({ workflow, name }) => workflow && /\/(release|publish)-[^/]+$/.test(name))
    .flatMap(({ name, path }) => releaseCacheUses(readFileSync(path, 'utf8')).map((b) => `${name} ${b}`));
  assert.deepEqual(bad, []);
});

test('the release-cache guard flags rust-cache, maven cache and an opted-in engine-wasm-pkg', () => {
  const yml = [
    '      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2',
    '          cache: maven',
    '      # - uses: Swatinem/rust-cache@v2',
    '      - uses: ./.github/actions/engine-wasm-pkg',
    '      - uses: ./.github/actions/engine-wasm-pkg',
    '        with:',
    "          rust-cache: 'false'",
  ].join('\n');
  assert.deepEqual(releaseCacheUses(yml), [
    'line 1: Swatinem/rust-cache',
    'line 2: cache: maven',
    "line 4: engine-wasm-pkg without rust-cache: 'false'",
  ]);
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
 * Script-injection guard (#2286): a value a dispatcher or caller controls must
 * reach shell code through `env:` and a quoted shell variable, never through a
 * `${{ }}` expression spliced into a `run:` script. Flags, inside `run:` blocks,
 * `${{ github.event.inputs.* }}`, `${{ inputs.* }}`, and `${{ steps.<id>.outputs.* }}`
 * where step `<id>` itself derives from `github.event.inputs` (laundering an
 * input through a step output does not make it safe).
 */
export function runInjections(name, text) {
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
      const refs = [...blk.matchAll(/steps\.([\w-]+)\.outputs/g)].map((o) => o[1]);
      if (/github\.event\.inputs\.|(^|[^.\w])inputs\./.test(blk) || refs.some((r) => tainted.has(r))) {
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
        const outs = [...expr.matchAll(/steps\.([\w-]+)\.outputs/g)].map((o) => o[1]);
        if (/github\.event\.inputs\.|(^|[^.\w])inputs\./.test(expr) || outs.some((o) => tainted.has(o))) {
          bad.push(`${name}:${j + 1}: \${{${expr.replace(/\s+/g, ' ')}}} interpolated into run:`);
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
  ].join('\n');
  const bad = runInjections('w', wf);
  assert.equal(bad.length, 8, bad.join('\n'));
  assert.match(bad[0], /w:9: .*steps\.old/);
  assert.match(bad[1], /inputs\.tool/);
  assert.match(bad[2], /github\.event\.inputs\.seeds/);
  assert.match(bad[3], /inputs\.fmt/);
  assert.match(bad[4], /steps\.old\.outputs\.fb/);
  assert.match(bad[5], /steps\.wc/);
  assert.match(bad[6], /steps\.hop/);
  assert.match(bad[7], /w:35: .*inputs\.multi/);
});
