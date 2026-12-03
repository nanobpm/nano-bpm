// Guard (#2375): every caching composite action verifies what it restores
// against a checksum pinned in this repository, on restore, failing closed.
// A cache entry is saved by whichever run first misses the key, so a
// compromised main-branch run could otherwise poison an executable that later
// jobs -- release jobs included -- restore and run.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import {
  lockedVersion,
  matches,
  parseManifest,
  recordDir,
  sha256File,
  treeDigest,
  verifyDir,
  verifyFile,
  verifyTree,
} from './cache-checksums.mjs';
import { duckdbVersion, lockedCrateVersion } from './libduckdb-version.mjs';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const actionsDir = join(root, '.github', 'actions');
const workflowsDir = join(root, '.github', 'workflows');
const pins = join(root, '.github', 'cache-checksums');
const read = (p) => readFileSync(p, 'utf8');
const code = (text) => text.split('\n').filter((l) => !/^\s*#/.test(l)).join('\n');

/**
 * Composites that verify a pinned checksum on restore in a script they call,
 * rather than through scripts/cache-checksums.mjs. Each entry names the file
 * and the evidence that it re-verifies a restored artifact.
 */
const VERIFIES_IN_SCRIPT = {
  // lib-openapi-generator.sh re-checks the pinned SHA-256 of the restored JAR:
  // the evidence is the restore-path call (on ${JAR}, not the fresh ${JAR}.tmp),
  // so dropping only that check is caught.
  'openapi-generator-cache': { file: 'scripts/lib-openapi-generator.sh', evidence: /\n\s*if ! verify_openapi_generator_jar "\$\{JAR\}"; then\n/ },
  // install.sh runs `sha256sum -c` on the (possibly restored) archive every time.
  'build-tools': { file: '.github/actions/build-tools/install.sh', evidence: /echo "\$sha  \$file" \| sha256sum -c -\n/ },
};

/** Violations for one composite action (name, action.yml text). */
export function violations(name, text) {
  const body = code(text);
  const cacheAt = body.search(/uses:\s*actions\/cache(\/restore)?@/);
  if (cacheAt < 0) return [];
  if (VERIFIES_IN_SCRIPT[name]) {
    const { file, evidence } = VERIFIES_IN_SCRIPT[name];
    return evidence.test(read(join(root, file))) ? [] : [`${name}: ${file} no longer re-verifies the restored artifact`];
  }
  const verifyAt = body.search(/node scripts\/cache-checksums\.mjs verify-(file|dir|tree)\b/);
  if (verifyAt < 0) return [`${name}: restores a cache without verifying a pinned checksum (scripts/cache-checksums.mjs)`];
  if (verifyAt < cacheAt) return [`${name}: verifies before the cache is restored`];
  // The verifying step must not be skippable (e.g. `if: cache-hit != 'true'`).
  // Inspect the WHOLE step: YAML allows `if:` before or after `run:`.
  const stepStart = body.lastIndexOf('\n    - ', verifyAt);
  const next = body.indexOf('\n    - ', verifyAt);
  const step = body.slice(stepStart, next < 0 ? body.length : next);
  if (/\n\s+if:/.test(step)) return [`${name}: the checksum verification step is conditional`];
  return [];
}

function composites() {
  return readdirSync(actionsDir)
    .filter((d) => existsSync(join(actionsDir, d, 'action.yml')))
    .map((d) => ({ name: d, text: read(join(actionsDir, d, 'action.yml')) }));
}

test('every caching composite verifies a pinned checksum on restore', () => {
  const cachers = composites().filter(({ text }) => /uses:\s*actions\/cache/.test(code(text)));
  assert.ok(cachers.length >= 6, `expected the caching composites, found ${cachers.map((c) => c.name)}`);
  assert.deepEqual(cachers.flatMap(({ name, text }) => violations(name, text)), []);
});

test('the guard catches the defect class', () => {
  const cache = `runs:\n  using: composite\n  steps:\n    - uses: actions/cache@v4\n      with:\n        path: x\n`;
  assert.equal(violations('x', cache).length, 1, 'unverified cache');
  const verify = `    - shell: bash\n      run: node scripts/cache-checksums.mjs verify-dir x p\n`;
  assert.deepEqual(violations('x', cache + verify), []);
  const before = `runs:\n  using: composite\n  steps:\n${verify}    - uses: actions/cache@v4\n`;
  assert.equal(violations('x', before).length, 1, 'verify before restore');
  const cond = `    - shell: bash\n      if: steps.cache.outputs.cache-hit != 'true'\n      run: node scripts/cache-checksums.mjs verify-dir x p\n`;
  assert.equal(violations('x', cache + cond).length, 1, 'conditional verify');
  const condAfter = `    - shell: bash\n      run: node scripts/cache-checksums.mjs verify-dir x p\n      if: steps.cache.outputs.cache-hit != 'true'\n`;
  assert.equal(violations('x', cache + condAfter).length, 1, 'conditional verify with if: after run:');
  assert.deepEqual(violations('x', cache + verify + `    - shell: bash\n      if: always()\n      run: echo next\n`), [], 'a later step\'s if: is not the verify step\'s');
  const commented = `    # run: node scripts/cache-checksums.mjs verify-dir x p\n`;
  assert.equal(violations('x', cache + commented).length, 1, 'comment is not a verify');
});

/** Every (tool, version) installed through ./.github/actions/cargo-tool. */
function cargoTools() {
  const out = [];
  const files = [
    ...readdirSync(workflowsDir).map((f) => join(workflowsDir, f)),
    ...composites().map(({ name }) => join(actionsDir, name, 'action.yml')),
  ];
  for (const f of files) {
    const parts = code(read(f)).split(/uses:\s*\.\/\.github\/actions\/cargo-tool\b/).slice(1);
    for (const p of parts) {
      const tool = p.match(/^\s+tool:\s*(\S+)/m)?.[1];
      const version = p.match(/^\s+version:\s*(.+?)\s*$/m)?.[1];
      out.push({ f, tool, version });
    }
  }
  return out;
}

const makefileWasmPack = () => read(join(root, 'Makefile')).match(/^WASM_PACK_VERSION := (\S+)/m)[1];

test('every pinned tool version has a checksum pin', () => {
  const uses = cargoTools();
  assert.ok(uses.length >= 5, 'found the cargo-tool uses');
  const wasmPack = makefileWasmPack();
  const missing = [];
  for (const { f, tool, version } of uses) {
    const v = version === '${{ steps.wasmpack.outputs.version }}' ? wasmPack : version;
    assert.ok(tool && /^\d+\.\d+\.\d+$/.test(v ?? ''), `${f}: cargo-tool needs a literal tool and pinned version (got ${tool}@${version})`);
    const p = join(pins, 'cargo-tool', `${tool}-${v}.sha256`);
    if (!existsSync(p)) missing.push(p);
  }
  const wb = lockedVersion(read(join(root, 'engine-wasm', 'Cargo.lock')), 'wasm-bindgen');
  const duckdb = duckdbVersion(lockedCrateVersion(read(join(root, 'processos', 'Cargo.lock'))));
  const xwin = uses.find((u) => u.tool === 'cargo-xwin').version;
  for (const p of [
    join(pins, 'wasm-pack-tools', `wasm-bindgen-${wb}.sha256`),
    join(pins, 'wasm-pack-tools', `wasm-pack-${wasmPack}.sha256`),
    join(pins, 'libduckdb', `${duckdb}.sha256`),
    join(pins, 'xwin', `${xwin}.sha256`),
  ]) {
    if (!existsSync(p)) missing.push(p);
  }
  assert.deepEqual(missing, [], 'pin the new version: node scripts/cache-checksums.mjs record <dir>');
});

test('every pin file parses and pins something', () => {
  const walk = (d) => readdirSync(d, { withFileTypes: true }).flatMap((e) => (e.isDirectory() ? walk(join(d, e.name)) : [join(d, e.name)]));
  for (const f of walk(pins)) {
    assert.ok(f.endsWith('.sha256'), `${f}: pin files end in .sha256`);
    assert.ok(parseManifest(read(f), f).some((p) => p.sha), `${f}: pins nothing`);
  }
});

// --- verifier behaviour -----------------------------------------------------

const scratch = () => mkdtempSync(join(process.env.TMPDIR ?? tmpdir(), 'cache-checksums-'));
const put = (dir, rel, content) => {
  mkdirSync(dirname(join(dir, rel)), { recursive: true });
  writeFileSync(join(dir, rel), content);
};
const pinOf = (dir, rel, pattern = rel) => ({ sha: sha256File(join(dir, rel)), pattern });

test('matches: `*` stays within one path segment', () => {
  assert.ok(matches('wasm-bindgen-*/wasm-bindgen', 'wasm-bindgen-abc/wasm-bindgen'));
  assert.ok(!matches('wasm-bindgen-*/wasm-bindgen', 'wasm-bindgen-a/b/wasm-bindgen'));
  assert.ok(matches('.*.lock', '.wasm-opt-x.lock'));
  assert.ok(!matches('a.b', 'aXb'), '`.` is literal');
});

test('verify-file: matching pin passes, tampered or unpinned binary fails', () => {
  const d = scratch();
  put(d, 'tool', 'good');
  const pins = [pinOf(d, 'tool')];
  assert.deepEqual(verifyFile(join(d, 'tool'), pins), []);
  put(d, 'tool', 'evil');
  assert.equal(verifyFile(join(d, 'tool'), pins).length, 1);
  assert.equal(verifyFile(join(d, 'other'), pins).length, 1, 'missing file');
  put(d, 'other', 'good');
  assert.equal(verifyFile(join(d, 'other'), pins).length, 1, 'no pin for that name');
});

test('verify-dir: every file pinned; extra files, tampering and escaping symlinks fail', () => {
  const d = scratch();
  put(d, 'wb-1/wasm-bindgen', 'bin');
  const pins = [pinOf(d, 'wb-1/wasm-bindgen', 'wb-*/wasm-bindgen')];
  assert.deepEqual(verifyDir(d, pins), []);
  assert.deepEqual(verifyDir(join(d, 'absent'), pins), [], 'cold cache (nothing restored) passes');
  put(d, 'wb-1/injected', 'x');
  assert.equal(verifyDir(d, pins).length, 1, 'unpinned extra file');
  const e = scratch();
  put(e, 'wb-1/wasm-bindgen', 'evil');
  assert.equal(verifyDir(e, pins).length, 1, 'tampered');
  const l = scratch();
  symlinkSync('/usr/bin/env', join(l, 'abs'));
  symlinkSync('../outside', join(l, 'rel'));
  assert.equal(verifyDir(l, []).length, 2, 'absolute and escaping symlinks');
  // Lexically-inside links whose real resolution escapes (review r4781720297).
  const m = scratch();
  const inner = join(m, 'cache');
  mkdirSync(inner);
  put(m, 'payload', 'unverified');
  symlinkSync('.', join(inner, 'alias'));
  symlinkSync('alias/../payload', join(inner, 'libduckdb.so'));
  assert.ok(verifyDir(inner, []).some((b) => b.startsWith('libduckdb.so:')), 'alias/.. redirect outside the cache');
  const g = scratch();
  symlinkSync('missing', join(g, 'dangling'));
  assert.equal(verifyDir(g, []).length, 1, 'dangling symlink');
  const ok = scratch();
  put(ok, 'lib.so.1', 'x');
  symlinkSync('lib.so.1', join(ok, 'lib.so'));
  assert.ok(verifyDir(ok, [pinOf(ok, 'lib.so.1')]).some((b) => b.startsWith('lib.so:')), 'alias needs its own pin');
  assert.deepEqual(
    verifyDir(ok, [pinOf(ok, 'lib.so.1'), { sha: pinOf(ok, 'lib.so.1').sha, pattern: 'lib.so' }]),
    [],
    'in-tree link whose content matches its own pin',
  );
  // Mismatched alias: a correctly pinned header exposed as the library (review r4782245849).
  const mm = scratch();
  put(mm, 'duckdb.h', 'header');
  symlinkSync('duckdb.h', join(mm, 'libduckdb.so'));
  const libPin = { sha: 'f'.repeat(64), pattern: 'libduckdb.so' };
  assert.ok(verifyDir(mm, [pinOf(mm, 'duckdb.h'), libPin]).some((b) => b.startsWith('libduckdb.so:')), 'mismatched alias');
  // Directory aliases are rejected outright.
  const da = scratch();
  put(da, 'sub/a', 'x');
  symlinkSync('sub', join(da, 'alias'));
  assert.ok(verifyDir(da, [{ sha: pinOf(da, 'sub/a').sha, pattern: 'sub/a' }]).some((b) => b.startsWith('alias:')), 'dir alias');
});

test('verify-tree: pinned digest, exclusions, tampering fails', () => {
  const d = scratch();
  put(d, 'xwin/crt/a.h', 'a');
  put(d, 'xwin/DONE', 'x86_64\nb\na\n');
  symlinkSync('a.h', join(d, 'xwin/crt/alias.h'));
  const digest = treeDigest(d, ['xwin/DONE']).digest;
  const pins = [{ exclude: 'xwin/DONE' }, { sha: digest, pattern: 'tree' }];
  assert.deepEqual(verifyTree(d, pins), []);
  put(d, 'xwin/DONE', 'x86_64\na\nb\n');
  assert.deepEqual(verifyTree(d, pins), [], 'excluded marker may change');
  put(d, 'xwin/crt/a.h', 'evil');
  assert.equal(verifyTree(d, pins).length, 1, 'tampered');
  assert.match(verifyTree(join(d, 'absent'), pins)[0], /empty or missing/, 'missing tree fails');
  const empty = scratch();
  assert.match(verifyTree(empty, pins)[0], /empty or missing/, 'empty tree fails');
  put(d, 'xwin/crt/a.h', 'a');
  put(d, 'xwin/DONE', '');
  assert.match(verifyTree(d, pins)[0], /marker missing or empty/, 'empty marker');
  rmSync(join(d, 'xwin/DONE'));
  assert.match(verifyTree(d, pins)[0], /marker missing or empty/, 'missing marker');
  symlinkSync('/nonexistent/DONE', join(d, 'xwin/DONE'));
  assert.ok(verifyTree(d, pins).some((b) => /excluded path is a symlink/.test(b)), 'excluded symlink marker');
  assert.equal(verifyTree(d, [pins[0]]).length, 1, 'needs exactly one tree pin');
});

test('verify-tree: a pinned symlink may not resolve onto an excluded, unhashed path', () => {
  const pinsFor = (d, ex) => [{ exclude: ex }, { sha: 'x', pattern: 'tree' }];
  const onto = scratch();
  put(onto, 'excluded/x', 'tool');
  mkdirSync(join(onto, 'bin'));
  symlinkSync('../excluded/x', join(onto, 'bin/tool'));
  assert.match(verifyTree(onto, pinsFor(onto, 'excluded/x'))[0], /excluded/, 'link onto an excluded file');
  const under = scratch();
  put(under, 'excluded/x', 'tool');
  mkdirSync(join(under, 'bin'));
  symlinkSync('../excluded/x', join(under, 'bin/tool'));
  assert.match(verifyTree(under, pinsFor(under, 'excluded'))[0], /excluded/, 'link under an excluded dir');
  const above = scratch();
  put(above, 'sub/DONE', 'x');
  put(above, 'sub/a', 'a');
  symlinkSync('sub', join(above, 'alias'));
  assert.match(verifyTree(above, pinsFor(above, 'sub/DONE'))[0], /excluded/, 'dir link containing an excluded file');
  const fine = scratch();
  put(fine, 'sub/a', 'a');
  put(fine, 'DONE', 'x');
  symlinkSync('sub/a', join(fine, 'b'));
  const digest = treeDigest(fine, ['DONE']).digest;
  assert.deepEqual(verifyTree(fine, [{ exclude: 'DONE' }, { sha: digest, pattern: 'tree' }]), [], 'unrelated exclude');
});

test('CLI fails closed on a missing pin file and on a mismatch', () => {
  const d = scratch();
  put(d, 'tool', 'x');
  const cli = (...args) => {
    try {
      execFileSync('node', [join(root, 'scripts', 'cache-checksums.mjs'), ...args], { stdio: 'pipe' });
      return 0;
    } catch (e) {
      return e.status;
    }
  };
  assert.equal(cli('verify-file', join(d, 'tool'), join(d, 'nope.sha256')), 1);
  writeFileSync(join(d, 'pin.sha256'), `${'0'.repeat(64)}  tool\n`);
  assert.equal(cli('verify-file', join(d, 'tool'), join(d, 'pin.sha256')), 1);
  writeFileSync(join(d, 'pin.sha256'), `# c\n${sha256File(join(d, 'tool'))}  tool\n`);
  assert.equal(cli('verify-file', join(d, 'tool'), join(d, 'pin.sha256')), 0);
});

test('lockedVersion reads exactly one locked crate', () => {
  const lock = '[[package]]\nname = "wasm-bindgen"\nversion = "0.2.1"\n\n[[package]]\nname = "wasm-bindgen-macro"\nversion = "0.2.1"\n';
  assert.equal(lockedVersion(lock, 'wasm-bindgen'), '0.2.1');
  assert.throws(() => lockedVersion('', 'wasm-bindgen'));
});

test('record: emits exactly the pins verify-dir needs, including file aliases (#2375)', () => {
  const d = scratch();
  put(d, 'lib/lib.so.1', 'x');
  put(d, 'bin/tool', 'y');
  symlinkSync('lib.so.1', join(d, 'lib/lib.so'));
  const text = recordDir(d);
  assert.match(text, /  lib\/lib\.so\n/, 'alias gets its own pin line');
  assert.deepEqual(verifyDir(d, parseManifest(text, 'recorded')), []);
  // Round-trips through the CLI too.
  const cli = execFileSync('node', [fileURLToPath(new URL('./cache-checksums.mjs', import.meta.url)), 'record', d], { encoding: 'utf8' });
  assert.equal(cli, text);
  // Entries verify-dir rejects are not silently recorded.
  const bad = scratch();
  put(bad, 'sub/f', 'z');
  symlinkSync('sub', join(bad, 'dirAlias'));
  assert.throws(() => recordDir(bad), /directory symlink not allowed/);
});

test('openapi-generator evidence requires the restore-path check, not just the pin (#2375)', () => {
  const { evidence } = VERIFIES_IN_SCRIPT['openapi-generator-cache'];
  const src = read(join(root, 'scripts/lib-openapi-generator.sh'));
  assert.ok(evidence.test(src));
  const dropped = src.replace(/\n\s*if ! verify_openapi_generator_jar "\$\{JAR\}"; then\n/, '\n  if false; then\n');
  assert.notEqual(dropped, src);
  assert.match(dropped, /OPENAPI_GENERATOR_SHA256/, 'the pin alone is still present');
  assert.ok(!evidence.test(dropped), 'dropping the restore-path verify must be caught');
});

// #2375 round 6: a restored xwin tree must be verified BEFORE cargo-xwin
// writes into it (a poisoned DONE symlink would redirect its fs::write).
test('xwin-cache verifies a restored tree before running cargo xwin', async () => {
  const { readFileSync } = await import('node:fs');
  const y = readFileSync(new URL('../.github/actions/xwin-cache/action.yml', import.meta.url), 'utf8');
  const firstVerify = y.indexOf('verify-tree');
  const firstRun = y.search(/^\s*cargo xwin cache xwin\s*$/m);
  assert.ok(firstVerify > 0 && firstRun > 0, 'both steps present');
  assert.ok(firstVerify < firstRun, 'verify-tree must precede cargo xwin cache xwin');
  assert.match(y, /-L "\$dir"/, 'symlinked cache root rejected');
  assert.ok(y.lastIndexOf('verify-tree') > firstRun, 'post-download verification retained');
});
