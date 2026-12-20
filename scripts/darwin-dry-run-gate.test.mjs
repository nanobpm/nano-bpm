// Pins the darwin dry-run gate of publish-c8ctl-binaries.yml (#2974).
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync, chmodSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { decide, decideBetween, parseLockfile, isNative, DARWIN_PATHS, LOCKFILE } from './darwin-dry-run-gate.mjs';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const pkg = (name, version, deps = []) =>
  `[[package]]\nname = "${name}"\nversion = "${version}"\nsource = "registry+https://github.com/rust-lang/crates.io-index"\n` +
  (deps.length ? `dependencies = [\n${deps.map((d) => ` "${d}",`).join('\n')}\n]\n` : '') +
  '\n';
const lock = (...pkgs) => `version = 4\n\n${pkgs.join('')}`;

test('parses name, version and dependency names (keeping full refs in depRefs)', () => {
  const [p] = parseLockfile(lock(pkg('ring', '0.17.8', ['cc 1.2.0', 'libc'])));
  assert.equal(p.name, 'ring');
  assert.equal(p.version, '0.17.8');
  assert.deepEqual(p.dependencies, ['cc', 'libc']);
  assert.deepEqual(p.depRefs, ['cc 1.2.0', 'libc']);
});

test('native: *-sys, the C build tools, and crates depending on them', () => {
  for (const p of [pkg('aws-lc-sys', '1.0.0'), pkg('cc', '1.2.0'), pkg('ring', '1.0.0', ['cc']), pkg('x', '1', ['cmake']), pkg('y', '1', ['bindgen 0.70.0'])]) {
    assert.ok(isNative(parseLockfile(p)[0]), p);
  }
  assert.ok(!isNative(parseLockfile(pkg('serde', '1.0.0', ['serde_derive']))[0]));
});

test('workflow, toolchain and nano-tls changes always run darwin', () => {
  for (const f of [...DARWIN_PATHS, 'server/crates/nano-tls/src/lib.rs']) {
    assert.equal(decide([f], '', '').darwin, true, f);
  }
});

test('a pure-Rust lockfile bump skips darwin', () => {
  const base = lock(pkg('serde', '1.0.0'), pkg('ring', '0.17.8', ['cc']));
  const head = lock(pkg('serde', '1.0.1'), pkg('ring', '0.17.8', ['cc']));
  assert.deepEqual(decide([LOCKFILE], base, head).darwin, false);
});

test('an added or bumped native crate runs darwin', () => {
  const base = lock(pkg('ring', '0.17.8', ['cc']));
  assert.equal(decide([LOCKFILE], base, lock(pkg('ring', '0.17.9', ['cc']))).darwin, true);
  assert.equal(decide([LOCKFILE], base, lock(pkg('ring', '0.17.8', ['cc']), pkg('aws-lc-sys', '0.30.0'))).darwin, true);
  // A crate that newly starts building C through cc.
  assert.equal(decide([LOCKFILE], lock(pkg('z', '1')), lock(pkg('z', '1', ['cc']))).darwin, true);
});

test('removing a native crate alone skips darwin', () => {
  const base = lock(pkg('serde', '1.0.0'), pkg('aws-lc-sys', '0.30.0'));
  assert.equal(decide([LOCKFILE], base, lock(pkg('serde', '1.0.0'))).darwin, false);
});

test('unrelated changes skip darwin', () => {
  assert.equal(decide(['engine-core/src/lib.rs'], '', '').darwin, false);
});

test('the real lockfile parses and contains known native crates', () => {
  const pkgs = parseLockfile(readFileSync(join(root, LOCKFILE), 'utf8'));
  assert.ok(pkgs.length > 100);
  assert.ok(pkgs.some((p) => p.name === 'cc'));
  assert.ok(pkgs.some(isNative));
});

test('the workflow wires the gate, the single darwin job and the supersede guard', () => {
  const wf = readFileSync(join(root, '.github/workflows/publish-c8ctl-binaries.yml'), 'utf8');
  // Every path that runs darwin must also trigger the workflow.
  for (const p of [...DARWIN_PATHS, LOCKFILE, 'server/crates/nano-tls/**']) {
    assert.ok(wf.includes(`- ${p}`), `pull_request.paths lacks ${p}`);
  }
  assert.match(wf, /node scripts\/darwin-dry-run-gate\.mjs/);
  assert.match(wf, /scripts\/run-unless-superseded\.sh/);
  // The darwin job's runner and targets come from the matrix file via prepare,
  // never hard-coded (no drift from .github/c8ctl-build-matrix.json).
  assert.match(wf, /runs-on: \$\{\{ needs\.prepare\.outputs\.darwin_os \}\}/);
  assert.match(wf, /targets: \$\{\{ needs\.prepare\.outputs\.darwin_targets \}\}/);
  assert.match(wf, /cargo build --release \$DARWIN_CARGO_TARGETS/);
  assert.doesNotMatch(wf, /--target (aarch64|x86_64)-apple-darwin/);
  assert.doesNotMatch(wf, /targets: [^$\n]*apple-darwin/);
  // A superseded PR run must never be CANCELLED (#2768).
  assert.match(wf, /cancel-in-progress: false/);
});

test('the build matrix keeps darwin out of build on pull_request only', async () => {
  const { buildMatrix, MATRIX_FILE, isDarwin } = await import('./c8ctl-build-matrix.mjs');
  const legs = JSON.parse(readFileSync(MATRIX_FILE, 'utf8'));
  assert.equal(legs.filter(isDarwin).length, 2);
  assert.deepEqual(buildMatrix(legs, 'pull_request').filter(isDarwin), []);
  assert.equal(buildMatrix(legs, 'pull_request').length, legs.length - 2);
  for (const ev of ['push', 'workflow_dispatch']) assert.deepEqual(buildMatrix(legs, ev), legs);
  const wf = readFileSync(join(root, '.github/workflows/publish-c8ctl-binaries.yml'), 'utf8');
  // `exclude` cannot remove `include` entries, so the matrix must come from prepare.
  assert.match(wf, /include: \$\{\{ fromJSON\(needs\.prepare\.outputs\.matrix\) \}\}/);
  assert.match(wf, /node scripts\/c8ctl-build-matrix\.mjs/);
  assert.doesNotMatch(wf, /^\s*exclude:/m);
  assert.doesNotMatch(wf, /^\s*- target: /m);
});

test('run-unless-superseded stops with success once the PR head moves', () => {
  const dir = mkdtempSync(join(tmpdir(), 'supersede-'));
  const gh = join(dir, 'gh');
  writeFileSync(gh, `#!/usr/bin/env bash\ncat "${join(dir, 'head')}"\n`);
  chmodSync(gh, 0o755);
  const env = { ...process.env, PATH: `${dir}:${process.env.PATH}`, GITHUB_REPOSITORY: 'o/r', PR_NUMBER: '1', PR_HEAD_SHA: 'aaa', SUPERSEDE_POLL_SECONDS: '0.2' };
  const script = join(root, 'scripts/run-unless-superseded.sh');
  const marker = join(dir, 'done');

  // Head unchanged: the command runs to completion and its status propagates.
  writeFileSync(join(dir, 'head'), 'aaa\n');
  execFileSync(script, ['bash', '-c', `sleep 0.5; touch ${marker}`], { env });
  assert.ok(readFileSync(marker, 'utf8') === '');
  assert.throws(() => execFileSync(script, ['bash', '-c', 'exit 3'], { env, stdio: 'pipe' }));

  // Head already moved: skipped, success.
  writeFileSync(join(dir, 'head'), 'bbb\n');
  const out = execFileSync(script, ['bash', '-c', 'exit 3'], { env, encoding: 'utf8' });
  assert.match(out, /before the build started/);

  // Head moves mid-build: stopped, success, and the command never finishes.
  writeFileSync(join(dir, 'head'), 'aaa\n');
  const marker2 = join(dir, 'done2');
  const flip = `(sleep 0.3; echo bbb > ${join(dir, 'head')}) & sleep 5; touch ${marker2}`;
  const out2 = execFileSync(script, ['bash', '-c', flip], { env, encoding: 'utf8' });
  assert.match(out2, /stopping this superseded build/);
  assert.throws(() => readFileSync(marker2));
});

test('lockfile changes main made after the PR branched are not blamed on the PR', () => {
  const dir = mkdtempSync(join(tmpdir(), 'gate-mb-'));
  const g = (...a) => execFileSync('git', ['-c', 'user.name=t', '-c', 'user.email=t@t', ...a], { cwd: dir, encoding: 'utf8' }).trim();
  const lockPath = join(dir, LOCKFILE);
  execFileSync('mkdir', ['-p', dirname(lockPath)]);
  g('init', '-q', '-b', 'main');
  writeFileSync(lockPath, lock(pkg('serde', '1.0.0'), pkg('ring', '0.17.8', ['cc'])));
  g('add', '-A'); g('commit', '-qm', 'base');
  g('checkout', '-qb', 'pr');
  writeFileSync(lockPath, lock(pkg('serde', '1.0.1'), pkg('ring', '0.17.8', ['cc'])));
  g('commit', '-qam', 'pr bumps serde');
  g('checkout', '-q', 'main');
  writeFileSync(lockPath, lock(pkg('serde', '1.0.0'), pkg('ring', '0.17.9', ['cc'])));
  g('commit', '-qam', 'main bumps ring');
  assert.equal(decideBetween('main', 'pr', dir).darwin, false);
});

test('a *-sys crate switching between two cc versions already in the lockfile is a native change', () => {
  const base = lock(pkg('cc', '1.1.0'), pkg('cc', '1.2.0'), pkg('foo-sys', '1.0.0', ['cc 1.1.0']));
  const head = lock(pkg('cc', '1.1.0'), pkg('cc', '1.2.0'), pkg('foo-sys', '1.0.0', ['cc 1.2.0']));
  const r = decide([LOCKFILE], base, head);
  assert.equal(r.darwin, true, r.reason);
});

test('the darwin dry run derives runner and targets from the matrix file', async () => {
  const { darwinDryRun, MATRIX_FILE, isDarwin } = await import('./c8ctl-build-matrix.mjs');
  const legs = JSON.parse(readFileSync(MATRIX_FILE, 'utf8'));
  const darwin = legs.filter(isDarwin);
  const d = darwinDryRun(legs);
  assert.equal(d.os, darwin[0].os);
  assert.equal(d.targets, darwin.map((l) => l.target).join(','));
  assert.equal(d.cargoTargets, darwin.map((l) => `--target ${l.target}`).join(' '));
  // Fails closed: one job cannot run on two runners, and no darwin legs is a broken matrix.
  assert.throws(() => darwinDryRun([{ target: 'a-apple-darwin', os: 'macos-14' }, { target: 'b-apple-darwin', os: 'macos-15' }]));
  assert.throws(() => darwinDryRun([{ target: 'x86_64-unknown-linux-gnu', os: 'ubuntu-24.04' }]));
  // The dry run builds with the darwin legs' LTO profile (#3742): a dry run
  // on fat LTO outlasts its cap while the release legs build thin.
  assert.equal(d.ltoFast, darwin[0].lto_fast === true);
  assert.equal(darwinDryRun([{ target: 'a-apple-darwin', os: 'm' }]).ltoFast, false);
  assert.equal(darwinDryRun([{ target: 'a-apple-darwin', os: 'm', lto_fast: true }]).ltoFast, true);
  assert.throws(() =>
    darwinDryRun([
      { target: 'a-apple-darwin', os: 'm', lto_fast: true },
      { target: 'b-apple-darwin', os: 'm' },
    ]),
  );
});
