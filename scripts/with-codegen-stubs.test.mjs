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
import { execFileSync, spawnSync } from 'node:child_process';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const SCRIPTS = ['with-codegen-stubs.sh', 'with-fmt-stubs.sh', 'fmt-stub-codegen.sh'];
const CREATED = ['server/src/stub_impls.rs', 'generated/Cargo.toml', 'generated-console/Cargo.toml', 'console/dist/index.html'];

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
