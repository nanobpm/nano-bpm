// Guard (#2004): a failing producer inside the determinism `cell` must fail
// the cell. Command substitutions (and `||` contexts) suppress errexit, which
// once masked failed emit/replay steps behind a successful digest printf.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, readFileSync, chmodSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const script = join(dirname(fileURLToPath(import.meta.url)), 'determinism-ci.sh');

// Stubs: corpus `emit` writes lines; replay writes a fixed record to --out.
function runCell({ emitFails = false, replayFails = false } = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'det-ci-'));
  try {
    const bin = join(dir, 'bin');
    spawnSync('mkdir', ['-p', bin]);
    writeFileSync(join(bin, 'determinism_corpus'),
      `#!/usr/bin/env bash\n${emitFails ? 'exit 1' : 'echo x >"$2"; echo y >>"$2"; echo z >>"$2"'}\n`);
    writeFileSync(join(bin, 'determinism_replay'), `#!/usr/bin/env bash
${replayFails ? 'exit 1' : ''}
while [ $# -gt 0 ]; do case "$1" in --out) out="$2"; shift;; --snapshot-out) touch "$2"; shift;; --resume) resume=1;; esac; shift; done
# A resumed tail is empty so head + tail equals an uninterrupted run.
if [ -n "\${resume:-}" ]; then : >"$out"; else echo r >"$out"; fi
`);
    for (const f of ['determinism_corpus', 'determinism_replay']) chmodSync(join(bin, f), 0o755);
    return spawnSync('bash', [script, 'cell', join(dir, 'out')], {
      env: { ...process.env, DET_TEST_BIN: bin, DET_RUNS: '1' }, encoding: 'utf8',
    });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test('cell succeeds with healthy producers (control)', () => {
  const r = runCell(); assert.equal(r.status, 0, r.stderr + r.stdout);
});

test('cell fails when corpus emit fails', () => {
  assert.notEqual(runCell({ emitFails: true }).status, 0);
});

test('cell fails when replay fails', () => {
  assert.notEqual(runCell({ replayFails: true }).status, 0);
});

// Guard (#2097): on a release commit the newest tag points at HEAD itself;
// the previous-release gate must compare against the tag BEFORE it.
function git(cwd, ...args) {
  const r = spawnSync('git', args, { cwd, encoding: 'utf8' });
  assert.equal(r.status, 0, r.stderr);
  return r.stdout;
}

function prevTagIn(setup) {
  const dir = mkdtempSync(join(tmpdir(), 'det-tag-'));
  try {
    git(dir, 'init', '-q');
    const commit = (m) => git(dir, '-c', 'user.name=t', '-c', 'user.email=t@t', 'commit', '-q', '--allow-empty', '-m', m);
    setup({ commit, tag: (t) => git(dir, 'tag', t) });
    spawnSync('mkdir', ['-p', join(dir, 'scripts')]);
    for (const f of ['determinism-ci.sh', 'lib-cargo-target-dir.sh', 'lib-require-bash.sh']) {
      writeFileSync(join(dir, 'scripts', f), readFileSync(join(dirname(script), f)));
    }
    const r = spawnSync('bash', [join(dir, 'scripts', 'determinism-ci.sh'), 'prev-tag'], { encoding: 'utf8' });
    assert.equal(r.status, 0, r.stderr);
    return r.stdout.trim();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test('prev-tag skips a release tag on HEAD itself (#2097)', () => {
  assert.equal(prevTagIn(({ commit, tag }) => {
    commit('a'); tag('v0.14.1'); commit('b'); tag('v0.15.0');
  }), 'v0.14.1');
});

test('prev-tag picks the newest tag below an untagged HEAD', () => {
  assert.equal(prevTagIn(({ commit, tag }) => {
    commit('a'); tag('v0.9.0'); commit('b'); tag('v0.10.0'); commit('c');
  }), 'v0.10.0');
});

// Guard (#2097): a head-only line is stripped only when the previous release
// lacks the API; stripping a switch it HAS flips its behaviour vs head's.
function strip(runnerSrc, prevSrc) {
  const dir = mkdtempSync(join(tmpdir(), 'det-strip-'));
  try {
    spawnSync('mkdir', ['-p', join(dir, 'prev', 'src')]);
    writeFileSync(join(dir, 'prev', 'src', 'lib.rs'), prevSrc);
    writeFileSync(join(dir, 'runner.rs'), runnerSrc);
    return spawnSync('bash', [script, 'strip-head-only', join(dir, 'runner.rs'), join(dir, 'prev')], { encoding: 'utf8' });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

const runnerSrc = 'a();\ne.set_x(true); // determinism:head-only(set_x)\nb();\n';

test('strip-head-only keeps the line when the previous release has the fn', () => {
  const r = strip(runnerSrc, 'pub fn set_x(&mut self, b: bool) {}\n');
  assert.equal(r.status, 0, r.stderr);
  assert.equal(r.stdout, runnerSrc);
});

test('strip-head-only drops the line when the previous release lacks the fn', () => {
  const r = strip(runnerSrc, 'pub fn set_xy() {}\n');
  assert.equal(r.status, 0, r.stderr);
  assert.equal(r.stdout, 'a();\nb();\n');
});

test('strip-head-only fails closed on a marker without a symbol', () => {
  assert.notEqual(strip('x(); // determinism:head-only\n', '').status, 0);
});

test('the real runner head-only markers all name a symbol', () => {
  const runner = join(dirname(script), '..', 'engine-core', 'examples', 'determinism', 'runner.rs');
  const r = spawnSync('bash', [script, 'strip-head-only', runner, join(dirname(script), '..', 'engine-core')], { encoding: 'utf8' });
  assert.equal(r.status, 0, r.stderr);
  assert.equal(r.stdout, readFileSync(runner, 'utf8'));
});
