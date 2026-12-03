// Guards scripts/ci-resource-watchdog.mjs (issue #2425): a server Test step that
// starves the hosted runner must fail with a logged diagnostic instead of losing
// the runner with no log.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  WATCHDOG_EXIT,
  breach,
  parseArgs,
  parseMeminfo,
  sample,
} from './ci-resource-watchdog.mjs';

const here = dirname(fileURLToPath(import.meta.url));
const script = join(here, 'ci-resource-watchdog.mjs');
const linux = process.platform === 'linux';

test('parseArgs splits options from the command', () => {
  const { opts, command } = parseArgs(['--min-mem-mb', '512', '--', 'cargo', 'nextest', 'run']);
  assert.equal(opts.minMemMb, 512);
  assert.deepEqual(command, ['cargo', 'nextest', 'run']);
  assert.throws(() => parseArgs(['cargo']));
  assert.throws(() => parseArgs(['--bogus', '1', '--', 'x']));
  assert.throws(() => parseArgs(['--min-mem-mb', 'x', '--', 'x']));
});

test('parseMeminfo reads MemAvailable and swap usage', () => {
  const m = parseMeminfo(
    'MemTotal: 16000000 kB\nMemAvailable: 2097152 kB\nSwapTotal: 4194304 kB\nSwapFree: 3145728 kB\n',
  );
  assert.deepEqual(m, { availMb: 2048, swapUsedMb: 1024 });
});

test('breach names each exhausted resource', () => {
  const opts = { minMemMb: 1000, minDiskMb: 1000, maxTasks: 100 };
  const ok = { availMb: 5000, diskMb: 5000, tmpDiskMb: 5000, threads: 10 };
  assert.equal(breach(ok, opts), null);
  assert.match(breach({ ...ok, availMb: 10 }, opts), /MemAvailable/);
  assert.match(breach({ ...ok, tmpDiskMb: 10 }, opts), /free disk/);
  assert.match(breach({ ...ok, threads: 101 }, opts), /threads/);
});

test('sample reads live host state', { skip: !linux }, () => {
  const s = sample();
  assert.ok(s.availMb > 0 && s.procs > 0 && s.threads >= s.procs);
});

test('passes the command exit status through', { skip: !linux }, () => {
  const r = spawnSync('node', [script, '--', 'sh', '-c', 'exit 7'], { encoding: 'utf8' });
  assert.equal(r.status, 7, r.stderr);
});

test('kills the whole command process group on a breach and dumps diagnostics', { skip: !linux }, () => {
  // A floor no host can meet forces a breach on the first sample. The command
  // spawns a grandchild that would outlive a plain child kill.
  const r = spawnSync(
    'node',
    [script, '--min-mem-mb', '1000000000', '--interval', '0.2', '--', 'sh', '-c', 'sleep 60 & echo $! ; wait'],
    { encoding: 'utf8', timeout: 20000 },
  );
  assert.equal(r.status, WATCHDOG_EXIT, r.stderr);
  assert.match(r.stderr, /BREACH: MemAvailable/);
  assert.match(r.stderr, /top processes by RSS/);
  const grandchild = Number(r.stdout.trim());
  assert.ok(grandchild > 0);
  let alive = true;
  try {
    process.kill(grandchild, 0);
  } catch {
    alive = false;
  }
  assert.equal(alive, false, 'the grandchild must be killed with the process group');
});

test('the server Test step runs nextest under the watchdog', () => {
  const ci = readFileSync(join(here, '..', '.github', 'workflows', 'ci.yml'), 'utf8');
  const job = ci.slice(ci.indexOf("name: server (clippy + test)"));
  const step = job.slice(job.indexOf('- name: Test'), job.indexOf('\n  console:'));
  assert.match(step, /node \.\.\/scripts\/ci-resource-watchdog\.mjs[^\n]*-- cargo nextest run/);
  assert.match(ci, /node --test scripts\/ci-resource-watchdog\.test\.mjs/);
});
