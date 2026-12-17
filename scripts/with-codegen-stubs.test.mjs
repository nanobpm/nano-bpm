// Guard (#3390): scripts/with-codegen-stubs.sh lets agents check a server/
// crate in a fresh clone without `make generate`. It must provide the codegen
// stubs and a console/dist placeholder while the command runs, remove exactly
// what it created, restore server/Cargo.lock, keep the exit status, and refuse
// (naming `make generate`) crates that need the real generated code.
//
// The live tests (NANO_CODEGEN_STUBS_LIVE=1) run real cargo against this
// checkout and need a tree without codegen: CI runs them in server (clippy)
// before `make generate`.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const SCRIPTS = ['with-codegen-stubs.sh', 'with-fmt-stubs.sh', 'fmt-stub-codegen.sh'];
const CREATED = ['server/src/stub_impls.rs', 'generated/Cargo.toml', 'generated-console/Cargo.toml', 'console/dist/index.html', 'console/dist-observe/index.html'];

function freshRepo() {
  const dir = mkdtempSync(join(process.env.TMPDIR || tmpdir(), 'codegen stubs '));
  execFileSync('git', ['init', '-q', dir]);
  mkdirSync(join(dir, 'scripts'));
  mkdirSync(join(dir, 'server', 'src'), { recursive: true });
  for (const f of SCRIPTS) copyFileSync(join(root, 'scripts', f), join(dir, 'scripts', f));
  writeFileSync(join(dir, 'server', 'Cargo.lock'), 'original\n');
  return dir;
}
const run = (dir, cmd) =>
  spawnSync(join(dir, 'scripts', 'with-codegen-stubs.sh'), ['sh', '-c', cmd], { cwd: dir, encoding: 'utf8' });
const present = (dir) => CREATED.filter((p) => existsSync(join(dir, p)));

test('stubs and console placeholder exist during the command and are removed after', () => {
  const dir = freshRepo();
  try {
    const r = run(dir, `for p in ${CREATED.join(' ')}; do [ -f "$p" ] || exit 7; done`);
    assert.equal(r.status, 0, r.stderr);
    assert.deepEqual(present(dir), []);
    assert.equal(existsSync(join(dir, 'console')), true, 'console/ itself is left alone');
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('server/Cargo.lock is restored and the exit status kept when the command fails', () => {
  const dir = freshRepo();
  try {
    const r = run(dir, 'echo changed > server/Cargo.lock; exit 3');
    assert.equal(r.status, 3);
    assert.equal(readFileSync(join(dir, 'server/Cargo.lock'), 'utf8'), 'original\n');
    assert.deepEqual(present(dir), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('a real console/dist is never touched', () => {
  const dir = freshRepo();
  try {
    mkdirSync(join(dir, 'console', 'dist'), { recursive: true });
    writeFileSync(join(dir, 'console/dist/index.html'), 'real\n');
    assert.equal(run(dir, 'true').status, 0);
    assert.equal(readFileSync(join(dir, 'console/dist/index.html'), 'utf8'), 'real\n');
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('no command is a usage error, not a re-entrant loop', () => {
  const dir = freshRepo();
  try {
    const r = spawnSync(join(dir, 'scripts', 'with-codegen-stubs.sh'), [], { cwd: dir, encoding: 'utf8', timeout: 20000 });
    assert.equal(r.status, 2, r.stderr);
    assert.match(r.stderr, /usage/);
    assert.deepEqual(present(dir), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

// A fake `cargo` on PATH: `cargo metadata` rewrites server/Cargo.lock (as a
// real resolve against the stubs can) and prints a tiny workspace where
// `search` needs the REST crate and `ui` needs the console crate. `gw` needs
// the console crate only when the resolve enables its `console` feature (a
// `console` feature flag or --all-features reaches `cargo metadata`).
function fakeCargo(dir) {
  const bin = join(dir, 'fakebin');
  mkdirSync(bin);
  const meta = JSON.stringify({
    packages: [['s', 'search'], ['u', 'ui'], ['g', 'gw'], ['r', 'nanobpm-gateway-rest'], ['c', 'nanobpm-console-api']].map(([id, name]) => ({ id, name })),
    resolve: { nodes: [{ id: 's', deps: [{ pkg: 'r' }] }, { id: 'u', deps: [{ pkg: 'c' }] }, { id: 'g', deps: [] }, { id: 'r', deps: [] }, { id: 'c', deps: [] }] },
    workspace_members: ['s', 'u', 'g'],
  });
  const withConsole = meta.replace(`{"id":"g","deps":[]}`, `{"id":"g","deps":[{"pkg":"c"}]}`);
  writeFileSync(join(bin, 'cargo'), `#!/bin/sh
if [ "$1" = metadata ]; then
  echo changed > Cargo.lock
  case " $* " in *console*|*" --all-features "*) echo '${withConsole}' ;; *) echo '${meta}' ;; esac
  exit 0
fi
exit 0
`, { mode: 0o755 });
  return { ...process.env, PATH: `${bin}:${process.env.PATH}` };
}

test('--list-generated-dependents restores server/Cargo.lock', () => {
  const dir = freshRepo();
  try {
    const r = spawnSync(join(dir, 'scripts', 'with-codegen-stubs.sh'), ['--list-generated-dependents'], { cwd: dir, encoding: 'utf8', env: fakeCargo(dir) });
    assert.equal(r.status, 0, r.stderr);
    assert.deepEqual(r.stdout.trim().split('\n').sort(), ['search', 'ui']);
    assert.equal(readFileSync(join(dir, 'server/Cargo.lock'), 'utf8'), 'original\n');
    assert.deepEqual(present(dir), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('only the stubbed generated crates count: real generated/ lets REST consumers through', () => {
  const dir = freshRepo();
  try {
    mkdirSync(join(dir, 'generated'));
    writeFileSync(join(dir, 'generated/Cargo.toml'), 'real\n');
    const env = fakeCargo(dir);
    const w = join(dir, 'scripts', 'with-codegen-stubs.sh');
    const ok = spawnSync(w, ['cargo', 'check', '-p', 'search'], { cwd: dir, encoding: 'utf8', env });
    assert.equal(ok.status, 0, ok.stderr);
    const refused = spawnSync(w, ['cargo', 'check', '-p', 'ui'], { cwd: dir, encoding: 'utf8', env });
    assert.equal(refused.status, 2, refused.stderr);
    assert.match(refused.stderr, /make generate/);
    assert.equal(readFileSync(join(dir, 'generated/Cargo.toml'), 'utf8'), 'real\n');
    assert.equal(readFileSync(join(dir, 'server/Cargo.lock'), 'utf8'), 'original\n');
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('feature flags reach the guard: console-enabled builds with a stubbed console crate are refused (#3446)', () => {
  const dir = freshRepo();
  try {
    mkdirSync(join(dir, 'generated'));
    writeFileSync(join(dir, 'generated/Cargo.toml'), 'real\n');
    const env = fakeCargo(dir);
    const w = join(dir, 'scripts', 'with-codegen-stubs.sh');
    const check = (...args) => spawnSync(w, ['cargo', 'check', ...args], { cwd: dir, encoding: 'utf8', env });
    assert.equal(check('-p', 'gw').status, 0, 'no console feature: gw does not need the console crate');
    for (const flags of [['--features', 'console'], ['--features=console'], ['-F', 'gw/console'], ['-Fconsole'], ['-F=console'], ['--all-features']]) {
      const r = check('-p', 'gw', ...flags);
      assert.equal(r.status, 2, `${flags.join(' ')}: ${r.stderr}`);
      assert.match(r.stderr, /make generate/);
    }
    assert.equal(readFileSync(join(dir, 'server/Cargo.lock'), 'utf8'), 'original\n');
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('attached and version-qualified package selectors are guarded (#3446)', () => {
  const dir = freshRepo();
  try {
    const env = fakeCargo(dir);
    const w = join(dir, 'scripts', 'with-codegen-stubs.sh');
    for (const sel of [['-pui'], ['-p', 'ui@0.1.0'], ['-pui@0.1.0'], ['-p=ui'], ['--package', 'ui@0.1.0'], ['--package=ui@0.1.0']]) {
      const r = spawnSync(w, ['cargo', 'check', ...sel], { cwd: dir, encoding: 'utf8', env });
      assert.equal(r.status, 2, `${sel.join(' ')}: ${r.stderr}`);
      assert.match(r.stderr, /package 'ui' depends on generated code/);
    }
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('overlapping invocations never restore or remove each other\'s state', async () => {
  const dir = freshRepo();
  try {
    // A changes the lockfile and holds; B starts meanwhile and must not run
    // (and back up A's temporary lockfile) until A has cleaned up.
    const a = spawn(join(dir, 'scripts', 'with-codegen-stubs.sh'),
      ['sh', '-c', 'echo A > server/Cargo.lock; touch a.started; sleep 2; [ -f console/dist-observe/index.html ] || exit 9'],
      { cwd: dir });
    const aDone = new Promise((res) => a.on('exit', (code) => res(code)));
    while (!existsSync(join(dir, 'a.started'))) await new Promise((r) => setTimeout(r, 50));
    const b = spawnSync(join(dir, 'scripts', 'with-codegen-stubs.sh'),
      ['sh', '-c', 'cat server/Cargo.lock'], { cwd: dir, encoding: 'utf8' });
    assert.equal(await aDone, 0);
    assert.equal(b.status, 0, b.stderr);
    assert.equal(b.stdout, 'original\n');
    assert.equal(readFileSync(join(dir, 'server/Cargo.lock'), 'utf8'), 'original\n');
    rmSync(join(dir, 'a.started'));
    assert.deepEqual(present(dir), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

const live = process.env.NANO_CODEGEN_STUBS_LIVE === '1';
const wrapper = join(root, 'scripts', 'with-codegen-stubs.sh');
const status = () => execFileSync('git', ['status', '--porcelain'], { cwd: root, encoding: 'utf8' });

test('live: a non-generated server crate checks and the tree stays clean', { skip: !live }, () => {
  const before = status();
  const r = spawnSync(wrapper, ['cargo', 'check', '--manifest-path', 'server/Cargo.toml', '-p', 'nano-tls'],
    { cwd: root, encoding: 'utf8', stdio: ['ignore', 'inherit', 'inherit'] });
  assert.equal(r.status, 0);
  assert.equal(status(), before);
  assert.equal(existsSync(join(root, 'generated')), false);
});

test('live: a generated-dependent crate is refused, naming make generate', { skip: !live }, () => {
  const before = status();
  const r = spawnSync(wrapper, ['cargo', 'check', '--manifest-path', 'server/Cargo.toml', '-p', 'nanobpmn-search'],
    { cwd: root, encoding: 'utf8' });
  assert.equal(r.status, 2, r.stderr);
  assert.match(r.stderr, /make generate/);
  assert.match(r.stderr, /nanobpm-gateway-rest-server/);
  assert.equal(status(), before);
});
