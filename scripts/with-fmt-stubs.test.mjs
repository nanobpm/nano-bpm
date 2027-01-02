// Guard (#2222): `make fmt` / `make fmt-check` must work in a fresh clone with
// no codegen and leave the tree clean. They run through
// scripts/with-fmt-stubs.sh, which must (a) provide the parse-only stubs while
// the command runs, (b) remove exactly the stubs it created afterwards, even
// when the command fails, (c) never touch a real generated file, (d) be
// re-entrant under an outer owner (the pre-push hook / CI job), and (e) restore
// server/Cargo.lock when cargo resolved it against a stub crate (#5289).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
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
    const bin = join(dir, 'nobin');
    mkdirSync(bin);
    // A PATH holding every tool the scripts need except flock.
    for (const tool of ['bash', 'sh', 'git', 'perl', 'cat', 'mkdir', 'rm', 'sleep', 'printf', 'dirname', 'mv', 'touch', 'grep', 'sed', 'cp', 'cmp']) {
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

// --- server/Cargo.lock (#5289): cargo resolves against the stub crates, which
// have fewer dependencies than the real ones, and rewrites the lock file.
const LOCK = 'server/Cargo.lock';
const readLock = (dir) => readFileSync(join(dir, LOCK), 'utf8');
function realCrates(dir, ...crates) {
  for (const c of crates) {
    mkdirSync(join(dir, c, 'src'), { recursive: true });
    writeFileSync(join(dir, c, 'Cargo.toml'), 'real\n');
    writeFileSync(join(dir, c, 'src', 'lib.rs'), 'pub mod apis;\n');
  }
}
function withRepo(fn) {
  return async () => {
    const dir = freshRepo();
    try { await fn(dir); } finally { rmSync(dir, { recursive: true, force: true }); }
  };
}

for (const status of [0, 3]) {
  test(`server/Cargo.lock is restored when the command exits ${status}, keeping earlier uncommitted changes`, withRepo((dir) => {
    writeFileSync(join(dir, LOCK), 'committed\n');
    execFileSync('git', ['add', LOCK], { cwd: dir });
    writeFileSync(join(dir, LOCK), 'edited before the run\n');
    const r = run(dir, `echo reduced > ${LOCK}; exit ${status}`);
    assert.equal(r.status, status, r.stderr);
    assert.equal(readLock(dir), 'edited before the run\n');
    assert.deepEqual(stubsPresent(dir), []);
    assert.deepEqual(readdirSync(join(dir, '.git')).filter((f) => f.includes('Cargo.lock')), [], 'no backup left behind');
  }));
}

for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) {
  test(`server/Cargo.lock is restored when the run is interrupted by ${signal}`, withRepo(async (dir) => {
    writeFileSync(join(dir, LOCK), 'original\n');
    // Own process group, signalled as a whole, as a terminal or harness does.
    const c = spawn(join(dir, 'scripts', 'with-fmt-stubs.sh'),
      ['sh', '-c', `echo reduced > ${LOCK}; touch started; sleep 30`], { cwd: dir, detached: true, stdio: 'ignore' });
    const done = new Promise((res) => c.on('exit', (code, sig) => res({ code, sig })));
    while (!existsSync(join(dir, 'started'))) await new Promise((r) => setTimeout(r, 20));
    process.kill(-c.pid, signal);
    const { code } = await done;
    assert.notEqual(code, 0);
    assert.equal(readLock(dir), 'original\n');
    assert.deepEqual(stubsPresent(dir), []);
  }));
}

test('server/Cargo.lock is restored after the command deleted it, and removed if it did not exist', withRepo((dir) => {
  assert.equal(run(dir, `echo new > ${LOCK}`).status, 0);
  assert.equal(existsSync(join(dir, LOCK)), false);
  writeFileSync(join(dir, LOCK), 'original\n');
  assert.equal(run(dir, `rm ${LOCK}`).status, 0);
  assert.equal(readLock(dir), 'original\n');
}));

test('a lock change made against the real generated crates is kept', withRepo((dir) => {
  realCrates(dir, 'generated', 'generated-console');
  writeFileSync(join(dir, LOCK), 'original\n');
  // server/src/stub_impls.rs is still stubbed; it does not affect the resolve.
  assert.equal(run(dir, `echo updated > ${LOCK}`).status, 0);
  assert.equal(readLock(dir), 'updated\n');
}));

for (const real of ['generated', 'generated-console']) {
  test(`server/Cargo.lock is restored when only ${real} is real`, withRepo((dir) => {
    realCrates(dir, real);
    writeFileSync(join(dir, LOCK), 'original\n');
    assert.equal(run(dir, `echo reduced > ${LOCK}`).status, 0);
    assert.equal(readLock(dir), 'original\n');
  }));
}

test('server/Cargo.lock is restored when the stubs were created externally', withRepo((dir) => {
  execFileSync(join(dir, 'scripts', 'fmt-stub-codegen.sh'), { cwd: dir });
  writeFileSync(join(dir, LOCK), 'original\n');
  assert.equal(run(dir, `echo reduced > ${LOCK}`).status, 0);
  assert.equal(readLock(dir), 'original\n');
  assert.deepEqual(stubsPresent(dir), STUBS);
}));
