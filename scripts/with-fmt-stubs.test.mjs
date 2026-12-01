// Guard (#2222): `make fmt` / `make fmt-check` must work in a fresh clone with
// no codegen and leave the tree clean. They run through
// scripts/with-fmt-stubs.sh, which must (a) provide the parse-only stubs while
// the command runs, (b) remove exactly the stubs it created afterwards, even
// when the command fails, (c) never touch a real generated file, and (d) be
// re-entrant under an outer owner (the pre-push hook / CI job).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const STUBS = ['server/src/stub_impls.rs', 'generated/Cargo.toml', 'generated-console/Cargo.toml'];

function freshRepo() {
  const dir = mkdtempSync(join(process.env.TMPDIR || tmpdir(), 'fmt stubs '));
  execFileSync('git', ['init', '-q', dir]);
  mkdirSync(join(dir, 'scripts'));
  mkdirSync(join(dir, 'server', 'src'), { recursive: true });
  for (const f of ['with-fmt-stubs.sh', 'fmt-stub-codegen.sh']) copyFileSync(join(root, 'scripts', f), join(dir, 'scripts', f));
  return dir;
}
const run = (dir, cmd) => spawnSync(join(dir, 'scripts', 'with-fmt-stubs.sh'), ['sh', '-c', cmd], { cwd: dir, encoding: 'utf8' });
const stubsPresent = (dir) => STUBS.filter((p) => existsSync(join(dir, p)));
const stateFile = (dir) => join(dir, '.git', 'fmt-stubs.created');

test('stubs exist during the command and are removed after success', () => {
  const dir = freshRepo();
  try {
    const r = run(dir, `for p in ${STUBS.join(' ')}; do [ -f "$p" ] || exit 7; done`);
    assert.equal(r.status, 0, r.stderr);
    assert.deepEqual(stubsPresent(dir), []);
    assert.equal(existsSync(stateFile(dir)), false);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('stubs are removed and the exit status propagates when the command fails', () => {
  const dir = freshRepo();
  try {
    assert.equal(run(dir, 'exit 3').status, 3);
    assert.deepEqual(stubsPresent(dir), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('a real generated file is never clobbered or removed', () => {
  const dir = freshRepo();
  try {
    writeFileSync(join(dir, 'server/src/stub_impls.rs'), 'real\n');
    assert.equal(run(dir, 'true').status, 0);
    assert.equal(readFileSync(join(dir, 'server/src/stub_impls.rs'), 'utf8'), 'real\n');
    assert.deepEqual(stubsPresent(dir), ['server/src/stub_impls.rs']);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('re-entrant under an outer owner: inner run leaves the outer stubs for the outer cleanup', () => {
  const dir = freshRepo();
  try {
    execFileSync(join(dir, 'scripts', 'fmt-stub-codegen.sh'), { cwd: dir });
    assert.equal(run(dir, 'true').status, 0);
    assert.deepEqual(stubsPresent(dir), STUBS);
    execFileSync(join(dir, 'scripts', 'fmt-stub-codegen.sh'), ['--cleanup'], { cwd: dir });
    assert.deepEqual(stubsPresent(dir), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('nested call under a wrapper leaves the stubs for the outer cleanup', () => {
  const dir = freshRepo();
  try {
    const inner = join(dir, 'scripts', 'with-fmt-stubs.sh');
    const r = run(dir, `"${inner}" true && for p in ${STUBS.join(' ')}; do [ -f "$p" ] || exit 7; done`);
    assert.equal(r.status, 0, r.stderr);
    assert.deepEqual(stubsPresent(dir), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('overlapping independent invocations never remove stubs the other still needs', async () => {
  const dir = freshRepo();
  try {
    const { spawn } = await import('node:child_process');
    const check = `for p in ${STUBS.join(' ')}; do [ -f "$p" ] || exit 7; done`;
    const go = (cmd) => new Promise((res) => {
      const c = spawn(join(dir, 'scripts', 'with-fmt-stubs.sh'), ['sh', '-c', cmd], { cwd: dir });
      c.on('exit', (code) => res(code));
    });
    // The first finishes (and cleans up) while the second is still running.
    const codes = await Promise.all([go(`${check}; sleep 0.3`), go(`sleep 0.1; ${check}; sleep 1; ${check}`)]);
    assert.deepEqual(codes, [0, 0]);
    assert.deepEqual(stubsPresent(dir), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('a lock left by a killed holder never blocks a later caller', () => {
  const dir = freshRepo();
  try {
    // A SIGKILLed holder leaves the lock file (and possibly stubs) behind.
    const r1 = spawnSync(join(dir, 'scripts', 'with-fmt-stubs.sh'), ['sh', '-c', 'kill -9 $PPID'], { cwd: dir, encoding: 'utf8' });
    assert.equal(r1.signal ?? 'SIGKILL', 'SIGKILL');
    writeFileSync(join(dir, '.git', 'fmt-stubs.lock'), '');
    const r = spawnSync(join(dir, 'scripts', 'with-fmt-stubs.sh'), ['true'], { cwd: dir, encoding: 'utf8', timeout: 10000 });
    assert.equal(r.status, 0, r.stderr);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test('the perl fallback serializes overlapping callers when flock(1) is absent', async () => {
  const dir = freshRepo();
  try {
    const { spawn } = await import('node:child_process');
    const bin = join(dir, 'nobin');
    mkdirSync(bin);
    // A PATH holding every tool the scripts need except flock.
    for (const tool of ['bash', 'sh', 'git', 'perl', 'cat', 'mkdir', 'rm', 'sleep', 'printf', 'dirname', 'mv', 'touch', 'grep', 'sed']) {
      const p = spawnSync('sh', ['-c', `command -v ${tool}`], { encoding: 'utf8' }).stdout.trim();
      if (p) execFileSync('ln', ['-s', p, join(bin, tool)]);
    }
    const env = { ...process.env, PATH: bin };
    const check = `for p in ${STUBS.join(' ')}; do [ -f "$p" ] || exit 7; done`;
    const go = (cmd) => new Promise((res) => {
      const c = spawn(join(dir, 'scripts', 'with-fmt-stubs.sh'), ['sh', '-c', cmd], { cwd: dir, env });
      c.on('exit', (code) => res(code));
    });
    const codes = await Promise.all([go(`${check}; sleep 0.3`), go(`sleep 0.1; ${check}; sleep 1; ${check}`)]);
    assert.deepEqual(codes, [0, 0]);
    assert.deepEqual(stubsPresent(dir), []);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
