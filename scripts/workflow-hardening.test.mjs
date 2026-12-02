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
